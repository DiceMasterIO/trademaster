//! Audited rollback of one transaction (`AdminOps::rollback_tx`).
//!
//! What may be reversed, and how, is decided by [`RollbackPlan`] and the `assess_*` functions of
//! the domain crate, which the in-memory engine uses too. This module loads and locks the live
//! rows they need, then writes the outcome in the same transaction.
//!
//! Lock order: `idempotency_keys` -> `rolled_back_txs` -> `subject_identities` ->
//! `iap_currency_grants` -> `auction_listings` -> `item_instances` -> `currency_accounts`, each
//! ascending by key. The tail is the order every player operation uses.

use crate::PgEconomy;
use crate::admin::AdminOps;
use crate::internal::{IdempotencyClaim, TxFailure, TxResult, decode_item_row};
use crate::stmt;
use chrono::{DateTime, Duration, Utc};
use serde_json::{Value, json};
use sqlx::postgres::PgRow;
use sqlx::{Postgres, Row, Transaction};
use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;
use trademaster_domain::{
    AccountId, AdminContext, CharacterId, CraftConsumedItem, CraftInputRestore, CurrencyAccount,
    CurrencyId, CurrencyPosting, EconomyError, EntityRef, EntityType, EventSource, EventType,
    IdempotencyKey, InstanceId, ItemFate, ItemHistoryEvent, ItemInstance, ListingId, PayoutStatus,
    RealmId, Result, RollbackBalanceCheck, RollbackItemAssessment, RollbackItemReturn,
    RollbackItemStatus, RollbackLeg, RollbackMode, RollbackPlan, RollbackReport, RollbackSale,
    RollbackSourceEvent, SalePayoutState, SubjectId, TxId, apply_merge_patch, assess_consumed_item,
    assess_created_item, assess_returned_item, canonical_request_hash, check_rollback_balances,
    checked_add_i64, describe_rollback_obstacle, expired_credit_warnings, redirect_promo_legs,
};
use uuid::Uuid;

/// How far the time inside a transaction ID may be from the time of its rows.
const MAX_ID_SKEW: Duration = Duration::days(1);

/// History of items: realm, item ids, earliest time, target tx, event types.
///
/// The references are collected first so that the event log is entered by primary key.
#[doc(hidden)]
pub const ITEM_HISTORY_SQL: &str = "\
    WITH refs AS MATERIALIZED ( \
        SELECT r.entity_id, r.occurred_at, r.event_id \
        FROM unnest($2::TEXT[]) AS wanted(item) \
        JOIN {{S}}.event_entity_refs r \
          ON r.realm_id = $1 AND r.entity_type = 'item' AND r.entity_id = wanted.item \
         AND r.occurred_at >= $3 \
    ) \
    SELECT refs.entity_id, e.tx_id, e.event_type, e.occurred_at, e.event_id, e.state_before, e.state_after \
    FROM refs JOIN {{S}}.economy_event_log e \
      ON e.event_id = refs.event_id AND e.occurred_at = refs.occurred_at \
    WHERE e.occurred_at >= $3 AND e.tx_id <> $4 AND e.event_type = ANY($5)";

/// Whether assessing takes the row locks that executing needs. A dry run reads only.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Access {
    ReadOnly,
    Locking,
}

impl Access {
    fn suffix(self, lock: &'static str) -> &'static str {
        match self {
            Self::ReadOnly => "",
            Self::Locking => lock,
        }
    }
}

struct StoredEvent {
    event_type: EventType,
    occurred_at: DateTime<Utc>,
    event_id: Uuid,
    state_before: Option<Value>,
    state_after: Option<Value>,
}

impl StoredEvent {
    fn decode(row: &PgRow) -> TxResult<Self> {
        Ok(Self {
            event_type: EventType::from_str(&row.try_get::<String, _>("event_type")?)?,
            occurred_at: row.try_get("occurred_at")?,
            event_id: row.try_get("event_id")?,
            state_before: row.try_get("state_before")?,
            state_after: row.try_get("state_after")?,
        })
    }

    fn source(&self) -> RollbackSourceEvent<'_> {
        RollbackSourceEvent {
            event_type: self.event_type,
            state_before: self.state_before.as_ref(),
            state_after: self.state_after.as_ref(),
        }
    }
}

/// Everything the database still holds about the target transaction.
struct TargetRecords {
    events: Vec<StoredEvent>,
    ledger: Vec<RollbackLeg>,
    /// Why the records may be incomplete, if they may be.
    archived: Option<String>,
}

/// Everything known about a rollback before any mutation.
#[derive(Default)]
struct RollbackAssessment {
    /// Items to give back, with the external account of their previous owner.
    returns: Vec<(RollbackItemReturn, AccountId)>,
    /// Minted or crafted items to destroy.
    removals: Vec<InstanceId>,
    /// Craft inputs to give back, with the external account of their owner.
    restores: Vec<(CraftConsumedItem, AccountId, CraftInputRestore)>,
    /// Items that cannot be given back and are marked for review by `Compensating` mode.
    taints: Vec<InstanceId>,
    /// Listings whose sale is reversed.
    sold_listings: Vec<ListingId>,
    /// Those of them whose payout is still held and is emptied by the reversal.
    held_listings: Vec<ListingId>,
    /// Provider transactions of the grants that are reversed.
    provider_grants: Vec<String>,
    /// First provider grant that a chargeback already took back.
    already_clawed_back: Option<String>,
    legs: Vec<RollbackLeg>,
    /// What the legs took instead of money that may still come back.
    replaced: Vec<(String, String)>,
    warnings: Vec<String>,
    balances: RollbackBalanceCheck,
    items: Vec<RollbackItemAssessment>,
    live_items: BTreeMap<InstanceId, ItemInstance>,
    accounts: BTreeMap<String, CurrencyAccount>,
    /// Reasons blocking `Strict` only.
    soft: Vec<String>,
    /// Reasons blocking every mode.
    hard: Vec<String>,
}

impl RollbackAssessment {
    fn into_report(self, target_tx_id: TxId, mode: RollbackMode) -> RollbackReport {
        RollbackReport {
            target_tx_id,
            rollback_tx_id: None,
            mode,
            executed: false,
            items: self.items,
            currency_reversals: self.balances.deltas,
            tainted_items: Vec::new(),
            warnings: self.warnings,
            blocking_reasons: self.hard.iter().chain(&self.soft).cloned().collect(),
            hard_blocking_reasons: self.hard,
            removed_items: Vec::new(),
            restored_items: Vec::new(),
        }
    }

    /// Fails with the reasons `mode` must not go ahead, if there are any.
    fn ensure_unblocked(&self, tx_id: TxId, mode: RollbackMode) -> Result<()> {
        if let Some(provider_tx_id) = &self.already_clawed_back {
            return Err(EconomyError::AlreadyClawedBack {
                provider_tx_id: provider_tx_id.clone(),
            });
        }
        let soft: &[String] = match mode {
            RollbackMode::Compensating => &[],
            RollbackMode::Strict | RollbackMode::DryRun => &self.soft,
        };
        let blocking: Vec<&str> = self.hard.iter().chain(soft).map(String::as_str).collect();
        if blocking.is_empty() {
            return Ok(());
        }
        Err(EconomyError::RollbackBlocked {
            tx_id,
            reason: blocking.join("; "),
        })
    }
}

impl AdminOps<'_> {
    /// Reverses the transaction `target_tx_id` as a whole, or refuses without writing anything.
    ///
    /// Trades, sold auctions, item and currency transfers, grants, mints and crafts can be
    /// reversed (see `EventType::rollback_support`), each once. Everything else is refused in
    /// every mode, and so is a transaction whose ledger or event partition was archived.
    ///
    /// - `DryRun` reports what would happen and every obstacle; it writes nothing, takes no
    ///   locks and ignores `idempotency_key`.
    /// - `Strict` fails with `RollbackBlocked` when an item changed owner again (even if it came
    ///   back since), is locked or changed, or when a debit would take a player below zero. A
    ///   later change that was itself rolled back, returning the item, does not count, so a
    ///   chain of transactions can be unwound newest first.
    /// - `Compensating` creates debt instead, and marks items it cannot give back as tainted.
    ///
    /// Reversing a provider grant counts as clawing it back: a later chargeback fails with
    /// `AlreadyClawedBack`, and so does a rollback after a chargeback.
    ///
    /// Reversed transactions are listed in `rolled_back_txs`, and reversed sales have
    /// `auction_sales_history.rolled_back_at` set, so that analytics can leave them out.
    pub async fn rollback_tx(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        target_tx_id: TxId,
        mode: RollbackMode,
        idempotency_key: &IdempotencyKey,
    ) -> Result<RollbackReport> {
        let engine = self.engine;
        if mode == RollbackMode::DryRun {
            return engine
                .execute_with_retries(|_| async move {
                    let (mut tx, now) = engine.begin_read_tx().await?;
                    let rolled_back: bool = stmt::query_scalar(&engine.sql(
                        "SELECT EXISTS (SELECT 1 FROM {{S}}.rolled_back_txs \
                                        WHERE realm_id = $1 AND target_tx_id = $2)",
                    ))
                    .bind(realm_id.as_str())
                    .bind(target_tx_id.as_uuid())
                    .fetch_one(&mut *tx)
                    .await?;
                    let (assessment, _) = engine
                        .assess_rollback_in_tx(
                            &mut tx,
                            realm_id,
                            target_tx_id,
                            rolled_back,
                            Access::ReadOnly,
                            now,
                        )
                        .await?;
                    tx.commit().await?;
                    Ok(assessment.into_report(target_tx_id, mode))
                })
                .await;
        }

        let req_hash = canonical_request_hash(
            "admin_rollback_tx",
            &json!({ "realm_id": realm_id, "target_tx_id": target_tx_id, "mode": mode }),
        )?;
        let req_hash = &req_hash;
        engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = engine.begin_tx().await?;
                if let IdempotencyClaim::Replay(cached) = engine
                    .claim_idempotency::<RollbackReport>(
                        &mut tx,
                        realm_id,
                        idempotency_key,
                        req_hash,
                        now,
                    )
                    .await?
                {
                    tx.commit().await?;
                    return Ok(cached);
                }

                // Claimed before anything is read: a concurrent rollback of the same target
                // waits here until this one has committed or given up.
                let rollback_tx_id = TxId::new_v7(now);
                let claimed = stmt::query(&engine.sql(
                    "INSERT INTO {{S}}.rolled_back_txs \
                     (realm_id, target_tx_id, rollback_tx_id, mode, rolled_back_at) \
                     VALUES ($1, $2, $3, $4, $5) \
                     ON CONFLICT (realm_id, target_tx_id) DO NOTHING",
                ))
                .bind(realm_id.as_str())
                .bind(target_tx_id.as_uuid())
                .bind(rollback_tx_id.as_uuid())
                .bind(mode.as_str())
                .bind(now)
                .execute(&mut *tx)
                .await?
                .rows_affected()
                    == 1;

                let (assessment, now) = engine
                    .assess_rollback_in_tx(
                        &mut tx,
                        realm_id,
                        target_tx_id,
                        !claimed,
                        Access::Locking,
                        now,
                    )
                    .await?;
                assessment.ensure_unblocked(target_tx_id, mode)?;
                let report = engine
                    .execute_rollback_in_tx(
                        &mut tx,
                        ctx,
                        realm_id,
                        target_tx_id,
                        rollback_tx_id,
                        mode,
                        idempotency_key,
                        assessment,
                        now,
                    )
                    .await?;
                engine
                    .complete_idempotency(&mut tx, realm_id, idempotency_key, &report)
                    .await?;
                tx.commit().await?;
                Ok(report)
            })
            .await
    }
}

impl PgEconomy {
    /// Loads and, for [`Access::Locking`], locks every row the rollback concerns, then judges
    /// it. Returns the time to judge and record the rollback by, taken once all locks are held.
    async fn assess_rollback_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        target_tx_id: TxId,
        rolled_back: bool,
        access: Access,
        begun_at: DateTime<Utc>,
    ) -> TxResult<(RollbackAssessment, DateTime<Utc>)> {
        let records = self
            .load_target_records(tx, realm_id, target_tx_id, begun_at)
            .await?;
        let mut out = RollbackAssessment::default();
        let Some(recorded_at) = records.events.iter().map(|e| e.occurred_at).min() else {
            out.hard.extend(records.archived);
            return Ok((out, begun_at));
        };

        let mut plan = RollbackPlan::build(
            records.events.iter().map(StoredEvent::source),
            &records.ledger,
        );
        self.resolve_plan_keys(tx, &mut plan, recorded_at).await?;
        out.hard.append(&mut plan.unsupported);
        out.hard.extend(records.archived);
        if rolled_back {
            out.hard
                .push("transaction was already rolled back".to_string());
        }

        let previous_owners = self
            .load_owner_accounts(tx, realm_id, &plan, access)
            .await?;
        self.assess_provider_grants(
            tx,
            realm_id,
            target_tx_id,
            &records.events,
            access,
            &mut out,
        )
        .await?;
        let payouts = self
            .load_payout_states(tx, realm_id, &plan.sales, recorded_at, access, &mut out)
            .await?;
        let payout_state = |sale: &RollbackSale| {
            payouts
                .get(&sale.listing_id)
                .cloned()
                .unwrap_or(SalePayoutState::PaidAtSale)
        };
        // The listings are locked by now, so the money has been held up to this moment.
        let held_until = match access {
            Access::Locking => self.refresh_now(tx).await?,
            Access::ReadOnly => begun_at,
        };
        match plan.currency_legs(held_until, payout_state) {
            Ok(legs) => out.legs = legs,
            Err(reason) => out.hard.push(reason),
        }
        out.hard
            .extend(ledger_mismatch(&records.ledger, !out.legs.is_empty()));
        out.sold_listings = plan.sales.iter().map(|s| s.listing_id).collect();
        out.held_listings = plan
            .sales
            .iter()
            .filter(|s| payout_state(s) == SalePayoutState::Held)
            .map(|s| s.listing_id)
            .collect();

        out.live_items = self
            .load_rollback_items(tx, realm_id, &plan, access)
            .await?;
        if access == Access::Locking {
            let renewed: Vec<_> = (out.legs.iter())
                .filter_map(|l| Some((l.renews.clone()?, l.posting.account_key.clone())))
                .collect();
            self.ensure_renewed_buckets_in_tx(tx, &renewed).await?;
        }
        out.accounts = self.load_rollback_accounts(tx, &out.legs, access).await?;
        let debited: Vec<&str> = (out.legs.iter())
            .filter(|l| l.posting.delta < 0)
            .map(|l| l.posting.account_key.as_str())
            .collect();
        let mut buckets = self
            .promo_buckets_in_tx(tx, &debited, &out.accounts)
            .await?;
        let now = match access {
            Access::Locking => self.refresh_now(tx).await?,
            Access::ReadOnly => begun_at,
        };
        out.legs = redirect_promo_legs(std::mem::take(&mut out.legs), &mut buckets, now);
        out.replaced = buckets.take_replaced();
        out.warnings = expired_credit_warnings(&out.legs, held_until);
        let live_owners = self.load_live_owners(tx, realm_id, &out.live_items).await?;
        let fates = self
            .load_item_fates(
                tx,
                realm_id,
                target_tx_id,
                &records.events,
                &plan,
                now,
                &mut out,
            )
            .await?;
        assess_items(&plan, &previous_owners, &live_owners, &fates, now, &mut out);
        assess_accounts(realm_id, &mut out);
        Ok((out, now))
    }

    /// Reads the events and ledger rows of a transaction and finds out whether that is all of
    /// them: the ledger and the event log are partitioned by week and archived separately.
    async fn load_target_records(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        target_tx_id: TxId,
        now: DateTime<Utc>,
    ) -> TxResult<TargetRecords> {
        let mut events = Vec::new();
        for row in stmt::query(&self.sql(
            "SELECT event_type, occurred_at, event_id, state_before, state_after \
             FROM {{S}}.economy_event_log \
             WHERE realm_id = $1 AND tx_id = $2 \
             ORDER BY occurred_at ASC, event_id ASC",
        ))
        .bind(realm_id.as_str())
        .bind(target_tx_id.as_uuid())
        .fetch_all(&mut **tx)
        .await?
        {
            events.push(StoredEvent::decode(&row)?);
        }

        let mut ledger = Vec::new();
        let mut times: Vec<DateTime<Utc>> = events.iter().map(|e| e.occurred_at).collect();
        for row in stmt::query(&self.sql(
            "SELECT currency_id, account_key, delta, occurred_at \
             FROM {{S}}.ledger_entries \
             WHERE realm_id = $1 AND tx_id = $2 \
             ORDER BY occurred_at ASC, entry_id ASC",
        ))
        .bind(realm_id.as_str())
        .bind(target_tx_id.as_uuid())
        .fetch_all(&mut **tx)
        .await?
        {
            times.push(row.try_get("occurred_at")?);
            ledger.push(RollbackLeg {
                currency_id: CurrencyId::from_stored(row.try_get::<String, _>("currency_id")?)?,
                posting: CurrencyPosting {
                    account_key: row.try_get("account_key")?,
                    delta: row.try_get("delta")?,
                },
                renews: None,
            });
        }

        // The ID carries the start of the transaction, give or take: IDs of one process only
        // ever increase, even when its clock steps back. A time far from the rows found, or
        // in the future, did not come from this engine's clock and says nothing.
        let started = tx_start_time(target_tx_id).filter(|at| {
            *at <= now + MAX_ID_SKEW && times.iter().all(|t| (*t - *at).abs() <= MAX_ID_SKEW)
        });
        times.extend(started);
        let (Some(first), Some(last)) = (times.iter().min(), times.iter().max()) else {
            return Err(unknown_tx(target_tx_id));
        };

        // Reading the tables above locked them against further detaching, so whatever is
        // attached now was attached then.
        let absent = self
            .unattached_partitions(tx, &["ledger_entries", "economy_event_log"], *first, *last)
            .await?;

        let archived = if !absent.is_empty() {
            Some(format!(
                "records of that time are no longer in the database (missing partitions: {})",
                absent.join(", ")
            ))
        } else if events.is_empty() && !ledger.is_empty() {
            Some("the transaction has ledger entries but no events".to_string())
        } else {
            None
        };
        if events.is_empty() && archived.is_none() {
            return Err(unknown_tx(target_tx_id));
        }
        Ok(TargetRecords {
            events,
            ledger,
            archived,
        })
    }

    /// Names of the weekly partitions of `parents` between two times that are not attached.
    async fn unattached_partitions(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        parents: &[&str],
        first: DateTime<Utc>,
        last: DateTime<Utc>,
    ) -> TxResult<Vec<String>> {
        Ok(stmt::query_scalar(
            "SELECT parent || '_' || to_char(week, 'IYYY\"w\"IW') \
             FROM unnest($4::TEXT[]) AS parent, \
                  generate_series(date_trunc('week', $2 AT TIME ZONE 'UTC'), \
                                  $3 AT TIME ZONE 'UTC', INTERVAL '7 days') AS week \
             WHERE NOT EXISTS ( \
                 SELECT 1 FROM pg_inherits i \
                 JOIN pg_class c ON c.oid = i.inhrelid \
                 JOIN pg_class p ON p.oid = i.inhparent \
                 JOIN pg_namespace n ON n.oid = p.relnamespace \
                 WHERE n.nspname = $1 AND p.relname = parent AND NOT i.inhdetachpending \
                   AND c.relname = parent || '_' || to_char(week, 'IYYY\"w\"IW')) \
             ORDER BY 1",
        )
        .bind(&self.config.schema)
        .bind(first)
        .bind(last)
        .bind(parents)
        .fetch_all(&mut **tx)
        .await?)
    }

    /// Finds out what became of the plan's items after the target transaction.
    ///
    /// Must run once the items are locked: whoever changed one has committed by then, so this
    /// sees their event whatever its time. There is no upper bound on the time, and the lower
    /// one leaves room for requests that waited for the item and carry the time they started.
    #[allow(clippy::too_many_arguments)]
    async fn load_item_fates(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        target_tx_id: TxId,
        target_events: &[StoredEvent],
        plan: &RollbackPlan,
        now: DateTime<Utc>,
        out: &mut RollbackAssessment,
    ) -> TxResult<BTreeMap<InstanceId, ItemFate>> {
        let items: BTreeMap<String, InstanceId> = (plan.item_ids().into_iter())
            .map(|id| (id.to_string(), id))
            .collect();
        let position = target_events
            .iter()
            .map(|e| (e.occurred_at, e.event_id))
            .max();
        let (Some(position), false) = (position, items.is_empty()) else {
            return Ok(BTreeMap::new());
        };
        let relevant: Vec<&str> = (EventType::ALL.iter())
            .filter(|t| t.is_item_history())
            .map(|t| t.as_str())
            .collect();
        let rows = stmt::query(&self.sql(ITEM_HISTORY_SQL))
            .bind(realm_id.as_str())
            .bind(items.keys().cloned().collect::<Vec<_>>())
            .bind(position.0 - MAX_ID_SKEW)
            .bind(target_tx_id.as_uuid())
            .bind(&relevant)
            .fetch_all(&mut **tx)
            .await?;
        let mut history = Vec::with_capacity(rows.len());
        for row in &rows {
            if let Some(id) = items.get(&row.try_get::<String, _>("entity_id")?) {
                let by = TxId::from_uuid(row.try_get("tx_id")?);
                history.push((*id, by, StoredEvent::decode(row)?));
            }
        }

        // Weeks in which the engine was down may have no partition. Only a week that is on
        // record as archived can have held events.
        let unattached = self
            .unattached_partitions(
                tx,
                &["economy_event_log", "event_entity_refs"],
                position.0,
                now.max(position.0),
            )
            .await?;
        let archived: Vec<String> = stmt::query_scalar(&self.sql(
            "SELECT partition_name FROM {{S}}.archived_partitions \
             WHERE partition_name = ANY($1) ORDER BY 1",
        ))
        .bind(&unattached)
        .fetch_all(&mut **tx)
        .await?;
        if !archived.is_empty() {
            out.hard.push(format!(
                "later events of the items were archived ({}), so it is unknown whether they moved on",
                archived.join(", ")
            ));
        }

        let history: Vec<_> = history
            .iter()
            .map(|(id, by, event)| ItemHistoryEvent {
                instance_id: *id,
                tx_id: *by,
                event: event.source(),
                recorded_later: (event.occurred_at, event.event_id) > position,
            })
            .collect();
        Ok(plan.item_fates(&history))
    }

    /// Replaces account keys recorded before a rekeying by the keys in use today.
    async fn resolve_plan_keys(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        plan: &mut RollbackPlan,
        recorded_at: DateTime<Utc>,
    ) -> TxResult<()> {
        let mut keys: Vec<&mut String> = plan
            .legs
            .iter_mut()
            .map(|l| &mut l.posting.account_key)
            .collect();
        for sale in &mut plan.sales {
            keys.extend(&mut sale.payout_escrow_key);
            keys.extend(
                sale.buyer_payment_legs
                    .iter_mut()
                    .map(|l| &mut l.account_key),
            );
            keys.extend(
                sale.seller_payout_legs
                    .iter_mut()
                    .map(|l| &mut l.account_key),
            );
        }
        self.resolve_keys(tx, keys, recorded_at).await
    }

    async fn resolve_keys(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        mut keys: Vec<&mut String>,
        recorded_at: DateTime<Utc>,
    ) -> TxResult<()> {
        if keys.is_empty() {
            return Ok(());
        }
        let recorded: Vec<String> = keys.iter().map(|k| (**k).clone()).collect();
        let current: Vec<String> = stmt::query_scalar(&self.sql(
            "SELECT {{S}}.resolve_account_key(k.key, $2) \
             FROM unnest($1::TEXT[]) WITH ORDINALITY AS k(key, position) ORDER BY k.position",
        ))
        .bind(&recorded)
        .bind(recorded_at)
        .fetch_all(&mut **tx)
        .await?;
        for (key, resolved) in keys.iter_mut().zip(current) {
            **key = resolved;
        }
        Ok(())
    }

    /// External accounts of the subjects that get items back, without anonymized ones. The
    /// share lock keeps an erasure from completing while an item is on its way back to them.
    async fn load_owner_accounts(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        plan: &RollbackPlan,
        access: Access,
    ) -> TxResult<BTreeMap<SubjectId, AccountId>> {
        let subjects: BTreeSet<Uuid> = plan
            .returns
            .iter()
            .map(|r| r.previous_owner)
            .chain(plan.consumed.iter().map(|c| c.item.owner_subject_id))
            .map(SubjectId::as_uuid)
            .collect();
        let mut accounts = BTreeMap::new();
        if subjects.is_empty() {
            return Ok(accounts);
        }
        let sql = self.sql(&format!(
            "SELECT subject_id, external_account_id, anonymized_at \
             FROM {{{{S}}}}.subject_identities \
             WHERE realm_id = $1 AND subject_id = ANY($2) \
             ORDER BY subject_id ASC{}",
            access.suffix(" FOR SHARE")
        ));
        for row in stmt::query(&sql)
            .bind(realm_id.as_str())
            .bind(subjects.into_iter().collect::<Vec<_>>())
            .fetch_all(&mut **tx)
            .await?
        {
            let external: Option<String> = row.try_get("external_account_id")?;
            let anonymized: Option<DateTime<Utc>> = row.try_get("anonymized_at")?;
            if let (Some(external), None) = (external, anonymized) {
                accounts.insert(
                    SubjectId::from_uuid(row.try_get("subject_id")?),
                    AccountId::from_stored(external)?,
                );
            }
        }
        Ok(accounts)
    }

    /// Locks the provider grants made by the target. A chargeback locks the same rows, so of
    /// the two only the first can take the money.
    async fn assess_provider_grants(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        target_tx_id: TxId,
        events: &[StoredEvent],
        access: Access,
        out: &mut RollbackAssessment,
    ) -> TxResult<()> {
        let provider_ids: Vec<&str> = events
            .iter()
            .filter(|e| e.event_type == EventType::CurrencyGranted)
            .filter_map(|e| e.state_after.as_ref()?.get("provider_tx_id")?.as_str())
            .collect();
        if provider_ids.is_empty() {
            return Ok(());
        }
        let sql = self.sql(&format!(
            "SELECT provider_tx_id, clawed_back_at FROM {{{{S}}}}.iap_currency_grants \
             WHERE realm_id = $1 AND provider_tx_id = ANY($2) AND tx_id = $3 \
             ORDER BY provider_tx_id ASC{}",
            access.suffix(" FOR UPDATE")
        ));
        for row in stmt::query(&sql)
            .bind(realm_id.as_str())
            .bind(&provider_ids)
            .bind(target_tx_id.as_uuid())
            .fetch_all(&mut **tx)
            .await?
        {
            let provider: String = row.try_get("provider_tx_id")?;
            let clawed_back: Option<DateTime<Utc>> = row.try_get("clawed_back_at")?;
            if clawed_back.is_some() {
                out.hard.push(format!(
                    "provider transaction `{provider}` was already clawed back"
                ));
                out.already_clawed_back
                    .get_or_insert_with(|| provider.clone());
            }
            out.provider_grants.push(provider);
        }
        Ok(())
    }

    /// Locks the sold listings and finds where the proceeds of each sale are now.
    async fn load_payout_states(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        sales: &[RollbackSale],
        sold_at: DateTime<Utc>,
        access: Access,
        out: &mut RollbackAssessment,
    ) -> TxResult<BTreeMap<ListingId, SalePayoutState>> {
        let mut states = BTreeMap::new();
        if sales.is_empty() {
            return Ok(states);
        }
        let ids: Vec<Uuid> = sales.iter().map(|s| s.listing_id.as_uuid()).collect();
        let sql = self.sql(&format!(
            "SELECT listing_id, payout_status FROM {{{{S}}}}.auction_listings \
             WHERE realm_id = $1 AND listing_id = ANY($2) \
             ORDER BY listing_id ASC{}",
            access.suffix(" FOR UPDATE")
        ));
        let mut statuses = BTreeMap::new();
        for row in stmt::query(&sql)
            .bind(realm_id.as_str())
            .bind(&ids)
            .fetch_all(&mut **tx)
            .await?
        {
            statuses.insert(
                ListingId::from_uuid(row.try_get("listing_id")?),
                PayoutStatus::from_str(&row.try_get::<String, _>("payout_status")?)?,
            );
        }

        for sale in sales {
            let id = sale.listing_id;
            let status = statuses.get(&id).copied().unwrap_or(PayoutStatus::Settled);
            let release = stmt::query(&self.sql(
                "SELECT e.state_after, e.occurred_at \
                 FROM {{S}}.event_entity_refs r \
                 JOIN {{S}}.economy_event_log e \
                   ON e.event_id = r.event_id AND e.occurred_at = r.occurred_at \
                 WHERE r.realm_id = $1 AND r.entity_type = 'listing' AND r.entity_id = $2 \
                   AND r.occurred_at >= $3 AND e.event_type = 'AuctionPayoutSettled' \
                 ORDER BY r.occurred_at DESC, r.event_id DESC LIMIT 1",
            ))
            .bind(realm_id.as_str())
            .bind(id.to_string())
            .bind(sold_at)
            .fetch_optional(&mut **tx)
            .await?;
            let (payload, released_at) = match &release {
                Some(row) => (
                    row.try_get::<Option<Value>, _>("state_after")?,
                    Some(row.try_get("occurred_at")?),
                ),
                None => (None, None),
            };
            let mut state = SalePayoutState::resolve(status, payload.as_ref());
            if let (SalePayoutState::ReleasedLater(legs), Some(at)) = (&mut state, released_at) {
                let keys = legs.iter_mut().map(|l| &mut l.account_key).collect();
                self.resolve_keys(tx, keys, at).await?;
            }
            // The sale put the payout into escrow and it was paid out since, but nothing says
            // to whom.
            if sale.payout_escrow_key.is_some()
                && status == PayoutStatus::Settled
                && released_at.is_none()
            {
                out.hard.push(format!(
                    "the record of releasing the held payout of listing {id} is missing"
                ));
            }
            states.insert(id, state);
        }
        Ok(states)
    }

    async fn load_rollback_items(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        plan: &RollbackPlan,
        access: Access,
    ) -> TxResult<BTreeMap<InstanceId, ItemInstance>> {
        let created = plan.minted.iter().chain(&plan.crafted);
        let ids: Vec<InstanceId> = (plan.returns.iter().map(|r| r.instance_id))
            .chain(created.map(|i| i.instance_id))
            .chain(plan.consumed.iter().map(|c| c.item.instance_id))
            .collect();
        if access == Access::Locking {
            return self.lock_items_ordered_in_tx(tx, realm_id, &ids).await;
        }
        let ids: Vec<Uuid> = ids.into_iter().map(InstanceId::as_uuid).collect();
        let rows = stmt::query(&self.sql(
            "SELECT instance_id, realm_id, template_id, account_id, character_id, container_id, \
                    quantity, binding_policy, lock_kind, lock_ref, lock_expires_at, version, metadata \
             FROM {{S}}.item_instances WHERE realm_id = $1 AND instance_id = ANY($2)",
        ))
        .bind(realm_id.as_str())
        .bind(&ids)
        .fetch_all(&mut **tx)
        .await?;
        rows.iter()
            .map(|row| decode_item_row(row).map(|item| (item.instance_id, item)))
            .collect()
    }

    async fn load_rollback_accounts(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        legs: &[RollbackLeg],
        access: Access,
    ) -> TxResult<BTreeMap<String, CurrencyAccount>> {
        let keys: BTreeSet<&str> = legs
            .iter()
            .flat_map(|l| [Some(l.posting.account_key.as_str()), l.renews.as_deref()])
            .flatten()
            .collect();
        let keys: Vec<&str> = keys.into_iter().collect();
        self.load_accounts_with_promos_in_tx(tx, &keys, access == Access::Locking)
            .await
    }

    /// Subjects of the accounts owning `items`. Accounts without one are left out rather than
    /// given one, because a dry run must not write.
    async fn load_live_owners(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        items: &BTreeMap<InstanceId, ItemInstance>,
    ) -> TxResult<BTreeMap<AccountId, SubjectId>> {
        let accounts: BTreeSet<&str> = items.values().map(|i| i.account_id.as_str()).collect();
        let mut owners = BTreeMap::new();
        for row in stmt::query(&self.sql(
            "SELECT external_account_id, subject_id FROM {{S}}.subject_identities \
             WHERE realm_id = $1 AND external_account_id = ANY($2)",
        ))
        .bind(realm_id.as_str())
        .bind(accounts.into_iter().collect::<Vec<_>>())
        .fetch_all(&mut **tx)
        .await?
        {
            owners.insert(
                AccountId::from_stored(row.try_get::<String, _>("external_account_id")?)?,
                SubjectId::from_uuid(row.try_get("subject_id")?),
            );
        }
        Ok(owners)
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_rollback_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: &AdminContext,
        realm_id: &RealmId,
        target_tx_id: TxId,
        rollback_tx_id: TxId,
        mode: RollbackMode,
        idempotency_key: &IdempotencyKey,
        mut plan: RollbackAssessment,
        now: DateTime<Utc>,
    ) -> TxResult<RollbackReport> {
        self.reverse_currency(tx, realm_id, rollback_tx_id, &mut plan, now)
            .await?;
        self.close_reversed_sales(tx, &plan, now).await?;
        if !plan.provider_grants.is_empty() {
            stmt::query(&self.sql(
                "UPDATE {{S}}.iap_currency_grants SET clawed_back_at = $3 \
                 WHERE realm_id = $1 AND provider_tx_id = ANY($2)",
            ))
            .bind(realm_id.as_str())
            .bind(&plan.provider_grants)
            .bind(now)
            .execute(&mut **tx)
            .await?;
        }
        let restored_items = self.reverse_items(tx, target_tx_id, &plan).await?;

        let touched: BTreeSet<InstanceId> = (plan.returns.iter().map(|(r, _)| r.instance_id))
            .chain(plan.removals.iter().copied())
            .chain(restored_items.iter().copied())
            .chain(plan.taints.iter().copied())
            .collect();
        let mut entity_refs = vec![EntityRef::new(
            EntityType::Account,
            ctx.operator_id.to_string(),
        )];
        entity_refs.extend(
            touched
                .iter()
                .map(|id| EntityRef::new(EntityType::Item, id.to_string())),
        );
        self.append_event_in_tx(
            tx,
            realm_id,
            rollback_tx_id,
            self.new_correlation_id(),
            None,
            Some(idempotency_key),
            Some(ctx.operator_id.as_str()),
            None,
            EventSource::GmCli,
            EventType::RollbackExecuted,
            Some(&ctx.reason),
            None,
            Some(json!({
                "target_tx_id": target_tx_id,
                "mode": mode,
                "tainted_items": &plan.taints,
                "removed_items": &plan.removals,
                "restored_items": &restored_items,
                "currency_reversals": &plan.balances.deltas,
                "rolled_back_listings": &plan.sold_listings,
            })),
            &entity_refs,
            now,
        )
        .await?;

        Ok(RollbackReport {
            target_tx_id,
            rollback_tx_id: Some(rollback_tx_id),
            mode,
            executed: true,
            items: plan.items,
            currency_reversals: plan.balances.deltas,
            tainted_items: plan.taints,
            warnings: plan.warnings,
            blocking_reasons: plan.soft,
            hard_blocking_reasons: Vec::new(),
            removed_items: plan.removals,
            restored_items,
        })
    }

    async fn reverse_currency(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        rollback_tx_id: TxId,
        plan: &mut RollbackAssessment,
        now: DateTime<Utc>,
    ) -> TxResult<()> {
        // Only Compensating gets here with accounts that end below zero.
        let indebted: Vec<&str> = (plan.balances.negative_accounts.keys())
            .map(String::as_str)
            .collect();
        if !indebted.is_empty() {
            stmt::query(&self.sql(
                "UPDATE {{S}}.currency_accounts SET allow_negative = TRUE \
                 WHERE account_key = ANY($1)",
            ))
            .bind(&indebted)
            .execute(&mut **tx)
            .await?;
            for key in indebted {
                if let Some(account) = plan.accounts.get_mut(key) {
                    account.allow_negative = true;
                }
            }
        }
        let mut postings: BTreeMap<CurrencyId, Vec<CurrencyPosting>> = BTreeMap::new();
        for leg in plan.legs.drain(..) {
            postings
                .entry(leg.currency_id)
                .or_default()
                .push(leg.posting);
        }
        let batches: Vec<_> = postings.into_iter().collect();
        self.remember_origins_in_tx(tx, &plan.replaced).await?;
        self.apply_postings_on_locked_in_tx(
            tx,
            realm_id,
            rollback_tx_id,
            &batches,
            &plan.accounts,
            now,
        )
        .await
    }

    async fn close_reversed_sales(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        plan: &RollbackAssessment,
        now: DateTime<Utc>,
    ) -> TxResult<()> {
        let uuids =
            |ids: &[ListingId]| -> Vec<Uuid> { ids.iter().map(|id| id.as_uuid()).collect() };
        if !plan.held_listings.is_empty() {
            let held = uuids(&plan.held_listings);
            for sql in [
                "UPDATE {{S}}.auction_listings \
                 SET payout_status = 'none', payout_hold_until = NULL, payout_amount = 0, \
                     version = version + 1 \
                 WHERE listing_id = ANY($1)",
                "DELETE FROM {{S}}.auction_escrow_legs \
                 WHERE listing_id = ANY($1) AND escrow_kind = 'payout'",
            ] {
                stmt::query(&self.sql(sql))
                    .bind(&held)
                    .execute(&mut **tx)
                    .await?;
            }
        }
        if !plan.sold_listings.is_empty() {
            // Sales are not indexed by listing; the other columns match an existing index.
            stmt::query(&self.sql(
                "UPDATE {{S}}.auction_sales_history h SET rolled_back_at = $2 \
                 FROM {{S}}.auction_listings l \
                 WHERE l.listing_id = ANY($1) AND h.listing_id = l.listing_id \
                   AND h.realm_id = l.realm_id AND h.template_id = l.template_id \
                   AND h.valuation_bucket = l.valuation_bucket \
                   AND h.currency_id = l.currency_id AND h.sold_at = l.closed_at",
            ))
            .bind(uuids(&plan.sold_listings))
            .bind(now)
            .execute(&mut **tx)
            .await?;
        }
        Ok(())
    }

    /// Moves, removes, restores and taints items. Returns the restored ones.
    async fn reverse_items(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        target_tx_id: TxId,
        plan: &RollbackAssessment,
    ) -> TxResult<Vec<InstanceId>> {
        let give_back = self.sql(
            "UPDATE {{S}}.item_instances \
             SET account_id = $2, character_id = $3, container_id = $4, \
                 binding_policy = COALESCE($5, binding_policy), version = version + 1 \
             WHERE instance_id = $1",
        );
        for (moved, account) in &plan.returns {
            stmt::query(&give_back)
                .bind(moved.instance_id.as_uuid())
                .bind(account.as_str())
                .bind(moved.previous_character.as_ref().map(CharacterId::as_str))
                .bind(moved.previous_container.as_str())
                .bind(moved.previous_binding.map(|b| b.as_str()))
                .execute(&mut **tx)
                .await?;
        }
        if !plan.removals.is_empty() {
            let ids: Vec<Uuid> = plan.removals.iter().map(|id| id.as_uuid()).collect();
            stmt::query(&self.sql("DELETE FROM {{S}}.item_instances WHERE instance_id = ANY($1)"))
                .bind(&ids)
                .execute(&mut **tx)
                .await?;
        }

        let recreate = self.sql(
            "INSERT INTO {{S}}.item_instances \
             (instance_id, realm_id, template_id, account_id, character_id, container_id, \
              quantity, binding_policy, lock_kind, lock_ref, lock_expires_at, version, metadata) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULL, NULL, NULL, $9, $10) \
             ON CONFLICT (instance_id) DO NOTHING",
        );
        let refill = self.sql(
            "UPDATE {{S}}.item_instances SET quantity = $2, version = version + 1 \
             WHERE instance_id = $1",
        );
        let mut restored = Vec::with_capacity(plan.restores.len());
        for (consumed, account, restore) in &plan.restores {
            let before = &consumed.item;
            let id = before.instance_id;
            let written = match restore {
                CraftInputRestore::Recreate => {
                    stmt::query(&recreate)
                        .bind(id.as_uuid())
                        .bind(before.realm_id.as_str())
                        .bind(before.template_id.as_str())
                        .bind(account.as_str())
                        .bind(before.character_id.as_ref().map(CharacterId::as_str))
                        .bind(before.container_id.as_str())
                        .bind(before.quantity)
                        .bind(before.binding_policy.as_str())
                        .bind(before.version.saturating_add(1))
                        .bind(&before.metadata)
                        .execute(&mut **tx)
                        .await?
                }
                CraftInputRestore::AddUnits => {
                    let current = plan.live_items.get(&id).map_or(0, |i| i.quantity);
                    let quantity = checked_add_i64(
                        current,
                        consumed.consumed_quantity,
                        "rollback_restore_input",
                    )?;
                    stmt::query(&refill)
                        .bind(id.as_uuid())
                        .bind(quantity)
                        .execute(&mut **tx)
                        .await?
                }
            };
            if written.rows_affected() != 1 {
                return Err(TxFailure::Domain(EconomyError::RollbackBlocked {
                    tx_id: target_tx_id,
                    reason: format!("craft input {id} could not be restored"),
                }));
            }
            restored.push(id);
        }

        // Reached in Compensating mode only: in Strict mode every taint is a blocking reason.
        let taint = self.sql(
            "UPDATE {{S}}.item_instances SET metadata = $2, version = version + 1 \
             WHERE instance_id = $1",
        );
        let mark = json!({ "tainted": true, "tainted_by_tx": target_tx_id });
        for item in plan.taints.iter().filter_map(|id| plan.live_items.get(id)) {
            stmt::query(&taint)
                .bind(item.instance_id.as_uuid())
                .bind(apply_merge_patch(&item.metadata, &mark))
                .execute(&mut **tx)
                .await?;
        }
        Ok(restored)
    }
}

fn unknown_tx(tx_id: TxId) -> TxFailure {
    TxFailure::Domain(EconomyError::NotFound {
        entity_type: "tx".to_string(),
        entity_id: tx_id.to_string(),
    })
}

/// Creation time embedded in a UUIDv7 transaction ID.
fn tx_start_time(tx_id: TxId) -> Option<DateTime<Utc>> {
    let uuid = tx_id.as_uuid();
    if uuid.get_version_num() != 7 {
        return None;
    }
    let (secs, nanos) = uuid.get_timestamp()?.to_unix();
    DateTime::from_timestamp(i64::try_from(secs).ok()?, nanos)
}

/// Explains why the ledger rows found cannot be the complete record of the transaction.
fn ledger_mismatch(ledger: &[RollbackLeg], moves_currency: bool) -> Option<String> {
    if ledger.is_empty() {
        return moves_currency
            .then(|| "the ledger entries of the transaction are missing".to_string());
    }
    let mut sums: BTreeMap<&CurrencyId, i128> = BTreeMap::new();
    for entry in ledger {
        *sums.entry(&entry.currency_id).or_default() += i128::from(entry.posting.delta);
    }
    let (currency, sum) = sums.into_iter().find(|(_, sum)| *sum != 0)?;
    Some(format!(
        "the ledger entries found for {currency} do not balance (off by {sum})"
    ))
}

fn assess_items(
    plan: &RollbackPlan,
    previous_owners: &BTreeMap<SubjectId, AccountId>,
    live_owners: &BTreeMap<AccountId, SubjectId>,
    fates: &BTreeMap<InstanceId, ItemFate>,
    now: DateTime<Utc>,
    out: &mut RollbackAssessment,
) {
    let live_items = std::mem::take(&mut out.live_items);
    let fate = |id: InstanceId| fates.get(&id).copied().unwrap_or_default();
    let lookup = |id: InstanceId| {
        let live = live_items.get(&id);
        let owner = live.and_then(|i| live_owners.get(&i.account_id).copied());
        (live, owner)
    };

    for moved in &plan.returns {
        let id = moved.instance_id;
        let (live, owner) = lookup(id);
        let mut status = assess_returned_item(moved, live, owner, fate(id), now);
        if status == RollbackItemStatus::CleanReturnable {
            if let Some(account) = previous_owners.get(&moved.previous_owner) {
                out.returns.push((moved.clone(), account.clone()));
            } else {
                out.soft.push(format!(
                    "original owner for item {id} was anonymized or missing"
                ));
                status = RollbackItemStatus::MovedDownstream;
                out.taints.push(id);
            }
        } else {
            out.soft.push(describe_rollback_obstacle(id, status));
            if live.is_some() {
                out.taints.push(id);
            }
        }
        out.items.push(RollbackItemAssessment {
            instance_id: id,
            original_owner_subject: Some(moved.previous_owner),
            current_owner_subject: owner,
            status,
        });
    }

    let minted = plan.minted.iter().map(|item| (item, false));
    let crafted = plan.crafted.iter().map(|item| (item, true));
    for (created, is_craft) in minted.chain(crafted) {
        let id = created.instance_id;
        let (live, owner) = lookup(id);
        let status = assess_created_item(created, live, owner, fate(id), now);
        if status == RollbackItemStatus::CleanReturnable {
            out.removals.push(id);
        } else if is_craft {
            // Giving the inputs back while an output survives would duplicate their value.
            out.hard.push(describe_rollback_obstacle(id, status));
        } else {
            out.soft.push(describe_rollback_obstacle(id, status));
            if live.is_some() {
                out.taints.push(id);
            }
        }
        out.items.push(RollbackItemAssessment {
            instance_id: id,
            original_owner_subject: None,
            current_owner_subject: owner,
            status,
        });
    }

    for consumed in &plan.consumed {
        let id = consumed.item.instance_id;
        let (live, owner) = lookup(id);
        let restore = assess_consumed_item(consumed, live, owner, fate(id), now);
        match (
            restore,
            previous_owners.get(&consumed.item.owner_subject_id),
        ) {
            (Ok(restore), Some(account)) => {
                out.restores
                    .push((consumed.clone(), account.clone(), restore));
            }
            (Ok(_), None) => out
                .hard
                .push(format!("owner of craft input {id} was anonymized")),
            (Err(reason), _) => out.hard.push(reason),
        }
    }
    out.live_items = live_items;
}

/// Checks the accounts to post to, then whether anything is left to reverse at all.
fn assess_accounts(realm_id: &RealmId, out: &mut RollbackAssessment) {
    for leg in &out.legs {
        let key = &leg.posting.account_key;
        // A dry run does not create the bucket a renewed credit goes to; the one it copies will do.
        let renewed = || leg.renews.as_ref().and_then(|key| out.accounts.get(key));
        let problem = match out.accounts.get(key).or_else(renewed) {
            None => "no longer exists",
            Some(a) if a.currency_id != leg.currency_id || &a.realm_id != realm_id => {
                "belongs to another currency or realm"
            }
            Some(_) => continue,
        };
        out.hard.push(format!("account `{key}` {problem}"));
    }
    out.balances = check_rollback_balances(&out.legs, |key| out.accounts.get(key));
    out.soft
        .extend(out.balances.negative_accounts.values().cloned());
    let has_effect = !out.legs.is_empty()
        || !out.returns.is_empty()
        || !out.removals.is_empty()
        || !out.restores.is_empty()
        || !out.taints.is_empty();
    if !has_effect && out.hard.is_empty() {
        out.hard
            .push("nothing affected by the transaction is left to reverse".to_string());
    }
}
