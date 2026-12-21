//! LiveOps administration primitives:
//! - 3-mode audited transaction rollbacks (`DryRun`, `Strict`, `Compensating`)
//! - External IAP currency grant tracking & chargeback clawbacks (with optional debt & auto-quarantine)
//! - Patch-day market baseline reset with discovery window
//! - Zero-vacuum weekly partition detachment for S3/Parquet archival

use crate::admin::AdminOps;
use crate::internal::{IdempotencyClaim, TxFailure, decode_currency_row};
use crate::migrate::advisory_lock_key;
use crate::player::PgCurrencyTransferResult;
use crate::sweeper::SweeperOps;
use chrono::{DateTime, Duration, Utc};
use rand::Rng;
use serde_json::{Value, json};
use sqlx::Row;
use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;
use trademaster_domain::{
    AccountId, AdminContext, CharacterId, ChargebackResult, ContainerId, CurrencyAccount,
    CurrencyBucket, CurrencyId, CurrencyPosting, EconomyError, EntityRef, EntityType, EventSource,
    EventType, IdempotencyKey, InstanceId, ListingId, PayoutStatus, ProviderTxId, RealmId, Result,
    RollbackCurrencyDelta, RollbackItemAssessment, RollbackItemStatus, RollbackMode,
    RollbackReport, SubjectId, TemplateId, TxId, apply_merge_patch, canonical_request_hash,
    player_currency_account_key, system_sink_stripe,
};
use uuid::Uuid;

impl AdminOps<'_> {
    /// Grants currency linked to an external IAP `provider_tx_id` (Steam, Apple, Stripe)
    /// so future chargebacks or refunds can be clawed back idempotently.
    #[allow(clippy::too_many_arguments)]
    pub async fn grant_currency_with_provider(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        provider_tx_id: &ProviderTxId,
        account_id: &AccountId,
        character_id: Option<&CharacterId>,
        currency_id: &CurrencyId,
        bucket: CurrencyBucket,
        expires_at: Option<DateTime<Utc>>,
        amount: i64,
        idempotency_key: &IdempotencyKey,
    ) -> Result<PgCurrencyTransferResult> {
        if amount <= 0 {
            return Err(EconomyError::InvalidInput {
                field: "amount".to_string(),
                reason: "grant amount must be strictly positive".to_string(),
            });
        }
        if bucket == CurrencyBucket::PromoExpiring && expires_at.is_none() {
            return Err(EconomyError::InvalidInput {
                field: "expires_at".to_string(),
                reason: "promo_expiring bucket requires expires_at".to_string(),
            });
        }
        let req_hash = canonical_request_hash(
            "admin_grant_currency_with_provider",
            &json!({
                "realm_id": realm_id, "provider_tx_id": provider_tx_id, "account_id": account_id,
                "character_id": character_id, "currency_id": currency_id, "bucket": bucket,
                "expires_at": expires_at, "amount": amount
            }),
        )?;
        let corr = self.engine.new_correlation_id();

        self.engine
            .execute_with_retries(|_| {
                let req_hash = req_hash.clone();
                async move {
                    let (mut tx, now) = self.engine.begin_tx().await?;
                    if let IdempotencyClaim::Replay(cached) = self
                        .engine
                        .claim_idempotency::<PgCurrencyTransferResult>(
                            &mut tx,
                            realm_id,
                            idempotency_key,
                            &req_hash,
                            now,
                        )
                        .await?
                    {
                        tx.commit().await?;
                        return Ok(cached);
                    }

                    // Ensure provider_tx_id is not duplicated across different idempotency keys.
                    let existing_iap = self.engine.sql(
                        "SELECT tx_id FROM {{S}}.iap_currency_grants \
                         WHERE realm_id = $1 AND provider_tx_id = $2",
                    );
                    if sqlx::query(&existing_iap)
                        .bind(realm_id.as_str())
                        .bind(provider_tx_id.as_str())
                        .fetch_optional(&mut *tx)
                        .await?
                        .is_some()
                    {
                        return Err(TxFailure::Domain(EconomyError::IdempotencyConflict {
                            key: provider_tx_id.to_string(),
                        }));
                    }

                    let subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, account_id, now)
                        .await?;
                    let owner_str = subj.to_string();

                    let stripe_seed: u64 = rand::rng().random();
                    let sink_key = system_sink_stripe(realm_id, "mint", currency_id, stripe_seed);
                    self.engine
                        .ensure_currency_account_in_tx(
                            &mut tx,
                            &sink_key,
                            realm_id,
                            "system",
                            None,
                            currency_id,
                            CurrencyBucket::Free,
                            None,
                            true,
                        )
                        .await?;

                    let player_key = player_currency_account_key(
                        realm_id,
                        &owner_str,
                        character_id,
                        currency_id,
                        bucket,
                        expires_at,
                    );
                    self.engine
                        .ensure_currency_account_in_tx(
                            &mut tx,
                            &player_key,
                            realm_id,
                            &owner_str,
                            character_id,
                            currency_id,
                            bucket,
                            expires_at,
                            false,
                        )
                        .await?;

                    let tx_id = TxId::new_v7(now);
                    let postings = vec![
                        CurrencyPosting {
                            account_key: sink_key,
                            delta: -amount,
                        },
                        CurrencyPosting {
                            account_key: player_key,
                            delta: amount,
                        },
                    ];
                    self.engine
                        .apply_postings_in_tx(&mut tx, realm_id, currency_id, tx_id, &postings, now)
                        .await?;

                    let ins_iap = self.engine.sql(
                        "INSERT INTO {{S}}.iap_currency_grants \
                         (realm_id, provider_tx_id, tx_id, subject_id, account_id, character_id, \
                          currency_id, bucket, expires_at, amount, granted_at, clawed_back_at) \
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, NULL)",
                    );
                    sqlx::query(&ins_iap)
                        .bind(realm_id.as_str())
                        .bind(provider_tx_id.as_str())
                        .bind(tx_id.as_uuid())
                        .bind(subj.as_uuid())
                        .bind(account_id.as_str())
                        .bind(character_id.map(CharacterId::as_str))
                        .bind(currency_id.as_str())
                        .bind(bucket.as_str())
                        .bind(expires_at)
                        .bind(amount)
                        .bind(now)
                        .execute(&mut *tx)
                        .await?;

                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(ctx.operator_id.as_str()),
                            None,
                            EventSource::GmCli,
                            EventType::CurrencyGranted,
                            Some(&ctx.reason),
                            None,
                            Some(json!({
                                "provider_tx_id": provider_tx_id,
                                "subject_id": subj,
                                "currency_id": currency_id,
                                "bucket": bucket,
                                "expires_at": expires_at,
                                "amount": amount
                            })),
                            &[EntityRef::new(EntityType::Account, owner_str)],
                            now,
                        )
                        .await?;

                    let res = PgCurrencyTransferResult { tx_id, postings };
                    self.engine
                        .complete_idempotency(&mut tx, realm_id, idempotency_key, &res)
                        .await?;
                    tx.commit().await?;
                    Ok(res)
                }
            })
            .await
    }

    /// Executes an audited IAP chargeback clawback by `provider_tx_id`, debiting the granted
    /// amount (permitting negative debt if already spent) and optionally auto-quarantining the account.
    pub async fn execute_chargeback_clawback(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        provider_tx_id: &ProviderTxId,
        auto_quarantine: bool,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ChargebackResult> {
        let req_hash = canonical_request_hash(
            "admin_chargeback_clawback",
            &json!({
                "realm_id": realm_id,
                "provider_tx_id": provider_tx_id,
                "auto_quarantine": auto_quarantine
            }),
        )?;
        let corr = self.engine.new_correlation_id();

        self.engine
            .execute_with_retries(|_| {
                let req_hash = req_hash.clone();
                async move {
                    let (mut tx, now) = self.engine.begin_tx().await?;
                    if let IdempotencyClaim::Replay(cached) = self
                        .engine
                        .claim_idempotency::<ChargebackResult>(
                            &mut tx,
                            realm_id,
                            idempotency_key,
                            &req_hash,
                            now,
                        )
                        .await?
                    {
                        tx.commit().await?;
                        return Ok(cached);
                    }

                    let sel = self.engine.sql(
                        "SELECT subject_id, account_id, character_id, currency_id, bucket, \
                                expires_at, amount, clawed_back_at \
                         FROM {{S}}.iap_currency_grants \
                         WHERE realm_id = $1 AND provider_tx_id = $2 \
                         FOR UPDATE",
                    );
                    let row = sqlx::query(&sel)
                        .bind(realm_id.as_str())
                        .bind(provider_tx_id.as_str())
                        .fetch_optional(&mut *tx)
                        .await?
                        .ok_or_else(|| EconomyError::NotFound {
                            entity_type: "iap_grant".to_string(),
                            entity_id: provider_tx_id.to_string(),
                        })?;

                    let clawed_at: Option<DateTime<Utc>> = row.try_get("clawed_back_at")?;
                    if clawed_at.is_some() {
                        return Err(TxFailure::Domain(EconomyError::AlreadyClawedBack {
                            provider_tx_id: provider_tx_id.to_string(),
                        }));
                    }

                    let subject_id = SubjectId::from_uuid(row.try_get("subject_id")?);
                    let ext_account: Option<String> = row.try_get("account_id")?;
                    let char_opt: Option<String> = row.try_get("character_id")?;
                    let character_id = char_opt.map(CharacterId::new).transpose()?;
                    let currency_id = CurrencyId::new(row.try_get::<String, _>("currency_id")?)?;
                    let bucket = CurrencyBucket::from_str(&row.try_get::<String, _>("bucket")?)?;
                    let expires_at: Option<DateTime<Utc>> = row.try_get("expires_at")?;
                    let amount: i64 = row.try_get("amount")?;

                    let owner_str = subject_id.to_string();
                    let player_key = player_currency_account_key(
                        realm_id,
                        &owner_str,
                        character_id.as_ref(),
                        &currency_id,
                        bucket,
                        expires_at,
                    );
                    self.engine
                        .ensure_currency_account_in_tx(
                            &mut tx,
                            &player_key,
                            realm_id,
                            &owner_str,
                            character_id.as_ref(),
                            &currency_id,
                            bucket,
                            expires_at,
                            true,
                        )
                        .await?;

                    // Allow negative balance on the player's debited bucket for chargeback debt!
                    let enable_debt = self.engine.sql(
                        "UPDATE {{S}}.currency_accounts SET allow_negative = TRUE WHERE account_key = $1",
                    );
                    sqlx::query(&enable_debt)
                        .bind(&player_key)
                        .execute(&mut *tx)
                        .await?;

                    let sink_key = system_sink_stripe(
                        realm_id,
                        "chargeback",
                        &currency_id,
                        rand::rng().random(),
                    );
                    self.engine
                        .ensure_currency_account_in_tx(
                            &mut tx,
                            &sink_key,
                            realm_id,
                            "system",
                            None,
                            &currency_id,
                            CurrencyBucket::Free,
                            None,
                            true,
                        )
                        .await?;

                    let tx_id = TxId::new_v7(now);
                    self.engine
                        .apply_postings_in_tx(
                            &mut tx,
                            realm_id,
                            &currency_id,
                            tx_id,
                            &[
                                CurrencyPosting {
                                    account_key: player_key.clone(),
                                    delta: -amount,
                                },
                                CurrencyPosting {
                                    account_key: sink_key,
                                    delta: amount,
                                },
                            ],
                            now,
                        )
                        .await?;

                    let resulting_balance: i64 = sqlx::query_scalar(&self.engine.sql(
                        "SELECT balance FROM {{S}}.currency_accounts WHERE account_key = $1",
                    ))
                    .bind(&player_key)
                    .fetch_one(&mut *tx)
                    .await?;

                    let mark_sql = self.engine.sql(
                        "UPDATE {{S}}.iap_currency_grants SET clawed_back_at = $3 \
                         WHERE realm_id = $1 AND provider_tx_id = $2",
                    );
                    sqlx::query(&mark_sql)
                        .bind(realm_id.as_str())
                        .bind(provider_tx_id.as_str())
                        .bind(now)
                        .execute(&mut *tx)
                        .await?;

                    let mut quarantined = false;
                    if auto_quarantine && let Some(ext) = ext_account {
                        let q_sql = self.engine.sql(
                            "INSERT INTO {{S}}.quarantined_accounts (realm_id, account_id, reason, quarantined_at) \
                             VALUES ($1, $2, $3, $4) \
                             ON CONFLICT (realm_id, account_id) DO UPDATE \
                             SET reason = EXCLUDED.reason, quarantined_at = EXCLUDED.quarantined_at",
                        );
                        sqlx::query(&q_sql)
                            .bind(realm_id.as_str())
                            .bind(&ext)
                            .bind(&ctx.reason)
                            .bind(now)
                            .execute(&mut *tx)
                            .await?;
                        quarantined = true;
                    }

                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(ctx.operator_id.as_str()),
                            None,
                            EventSource::GmCli,
                            EventType::ChargebackClawback,
                            Some(&ctx.reason),
                            None,
                            Some(json!({
                                "provider_tx_id": provider_tx_id,
                                "subject_id": subject_id,
                                "currency_id": &currency_id,
                                "clawed_back_amount": amount,
                                "resulting_balance": resulting_balance,
                                "account_quarantined": quarantined,
                            })),
                            &[EntityRef::new(EntityType::Account, owner_str)],
                            now,
                        )
                        .await?;

                    let result = ChargebackResult {
                        provider_tx_id: provider_tx_id.clone(),
                        tx_id,
                        subject_id,
                        currency_id,
                        clawed_back_amount: amount,
                        resulting_balance,
                        account_quarantined: quarantined,
                    };
                    self.engine
                        .complete_idempotency(&mut tx, realm_id, idempotency_key, &result)
                        .await?;
                    tx.commit().await?;
                    Ok(result)
                }
            })
            .await
    }

    /// Executes an audited LiveOps rollback of `target_tx_id` in one of three explicit modes:
    /// - `DryRun`: Returns blast-radius & downstream-contamination report with zero writes.
    /// - `Strict`: Aborts if any item moved downstream/locked/modified or if currency reversal causes debt.
    /// - `Compensating`: Reverses currency (permitting negative debt) and taints moved downstream items.
    pub async fn rollback_tx(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        target_tx_id: TxId,
        mode: RollbackMode,
        idempotency_key: &IdempotencyKey,
    ) -> Result<RollbackReport> {
        let req_hash = canonical_request_hash(
            "admin_rollback_tx",
            &json!({ "realm_id": realm_id, "target_tx_id": target_tx_id, "mode": mode }),
        )?;
        let corr = self.engine.new_correlation_id();

        self.engine
            .execute_with_retries(|_| {
                let req_hash = req_hash.clone();
                async move {
                    let (mut tx, now) = self.engine.begin_tx().await?;
                    if mode != RollbackMode::DryRun
                        && let IdempotencyClaim::Replay(cached) = self
                            .engine
                            .claim_idempotency::<RollbackReport>(
                                &mut tx,
                                realm_id,
                                idempotency_key,
                                &req_hash,
                                now,
                            )
                            .await?
                    {
                        tx.commit().await?;
                        return Ok(cached);
                    }

                    let ev_sql = self.engine.sql(
                        "SELECT event_type, state_before, state_after \
                         FROM {{S}}.economy_event_log \
                         WHERE realm_id = $1 AND tx_id = $2 \
                         ORDER BY occurred_at ASC, event_id ASC",
                    );
                    let ev_rows = sqlx::query(&ev_sql)
                        .bind(realm_id.as_str())
                        .bind(target_tx_id.as_uuid())
                        .fetch_all(&mut *tx)
                        .await?;

                    let le_sql = self.engine.sql(
                        "SELECT currency_id, account_key, delta \
                         FROM {{S}}.ledger_entries \
                         WHERE realm_id = $1 AND tx_id = $2 \
                         ORDER BY occurred_at ASC, entry_id ASC",
                    );
                    let le_rows = sqlx::query(&le_sql)
                        .bind(realm_id.as_str())
                        .bind(target_tx_id.as_uuid())
                        .fetch_all(&mut *tx)
                        .await?;

                    if ev_rows.is_empty() && le_rows.is_empty() {
                        return Err(TxFailure::Domain(EconomyError::NotFound {
                            entity_type: "tx".to_string(),
                            entity_id: target_tx_id.to_string(),
                        }));
                    }

                    // Prevent double-rollback across different idempotency keys.
                    let dup_rb_sql = self.engine.sql(
                        "SELECT 1 FROM {{S}}.economy_event_log \
                         WHERE realm_id = $1 \
                           AND event_type = 'RollbackExecuted' \
                           AND state_after->>'target_tx_id' = $2 \
                         LIMIT 1",
                    );
                    if sqlx::query(&dup_rb_sql)
                        .bind(realm_id.as_str())
                        .bind(target_tx_id.to_string())
                        .fetch_optional(&mut *tx)
                        .await?
                        .is_some()
                    {
                        return Err(TxFailure::Domain(EconomyError::RollbackBlocked {
                            tx_id: target_tx_id,
                            reason: "transaction was already rolled back".to_string(),
                        }));
                    }

                    // 0. Lock any auction_listings referenced by AuctionBuyout/AuctionExpired BEFORE
                    // locking item_instances (strict global lock order: auction_listings -> items -> currency).
                    let mut referenced_listings: BTreeSet<ListingId> = BTreeSet::new();
                    for r in &ev_rows {
                        let ev_type: String = r.try_get("event_type")?;
                        if ev_type == EventType::AuctionBuyout.as_str()
                            || ev_type == EventType::AuctionExpired.as_str()
                        {
                            let after: Option<Value> = r.try_get("state_after")?;
                            if let Some(lid_str) = after
                                .as_ref()
                                .and_then(|a| a.get("listing"))
                                .and_then(|l| l.get("listing_id"))
                                .and_then(Value::as_str)
                                && let Ok(lid) = lid_str.parse::<ListingId>()
                            {
                                referenced_listings.insert(lid);
                            }
                        }
                    }
                    let mut locked_listing_payout_status: BTreeMap<ListingId, PayoutStatus> =
                        BTreeMap::new();
                    for lid in referenced_listings {
                        let l = self
                            .engine
                            .lock_auction_in_tx(&mut tx, realm_id, lid)
                            .await?;
                        locked_listing_payout_status.insert(lid, l.payout_status);
                    }

                    // Parse moved item snapshots from ItemMovedContainer, TradeCommitted, and AuctionBuyout/AuctionExpired.
                    struct ItemMoveMeta {
                        instance_id: InstanceId,
                        orig_subj: Option<SubjectId>,
                        expected_post_subj: Option<SubjectId>,
                        orig_qty: i64,
                        orig_char: Option<CharacterId>,
                        orig_container: ContainerId,
                    }
                    let mut item_moves: Vec<ItemMoveMeta> = Vec::new();
                    for r in &ev_rows {
                        let ev_type: String = r.try_get("event_type")?;
                        if ev_type == EventType::ItemMovedContainer.as_str() {
                            let before: Option<Value> = r.try_get("state_before")?;
                            let after: Option<Value> = r.try_get("state_after")?;
                            if let (Some(b), Some(a)) = (before, after)
                                && let Some(iid_str) = b.get("instance_id").and_then(Value::as_str)
                                && let Ok(iid) = iid_str.parse::<InstanceId>()
                            {
                                item_moves.push(ItemMoveMeta {
                                    instance_id: iid,
                                    orig_subj: b
                                        .get("owner_subject_id")
                                        .and_then(Value::as_str)
                                        .and_then(|s| s.parse::<SubjectId>().ok()),
                                    expected_post_subj: a
                                        .get("owner_subject_id")
                                        .and_then(Value::as_str)
                                        .and_then(|s| s.parse::<SubjectId>().ok()),
                                    orig_qty: b.get("quantity").and_then(Value::as_i64).unwrap_or(0),
                                    orig_char: b
                                        .get("character_id")
                                        .and_then(Value::as_str)
                                        .and_then(|s| CharacterId::new(s).ok()),
                                    orig_container: b
                                        .get("container_id")
                                        .and_then(Value::as_str)
                                        .and_then(|s| ContainerId::new(s).ok())
                                        .unwrap_or_else(|| {
                                            self.engine
                                                .config
                                                .default_trade_receive_container
                                                .clone()
                                        }),
                                });
                            }
                        } else if ev_type == EventType::TradeCommitted.as_str()
                            || ev_type == EventType::AuctionBuyout.as_str()
                            || ev_type == EventType::AuctionExpired.as_str()
                        {
                            let after: Option<Value> = r.try_get("state_after")?;
                            if let Some(arr) = after
                                .as_ref()
                                .and_then(|a| a.get("item_moves"))
                                .and_then(Value::as_array)
                            {
                                for mv in arr {
                                    if let Some(iid_str) =
                                        mv.get("instance_id").and_then(Value::as_str)
                                        && let Ok(iid) = iid_str.parse::<InstanceId>()
                                    {
                                        item_moves.push(ItemMoveMeta {
                                            instance_id: iid,
                                            orig_subj: mv
                                                .get("before_owner_subject_id")
                                                .and_then(Value::as_str)
                                                .and_then(|s| s.parse::<SubjectId>().ok()),
                                            expected_post_subj: mv
                                                .get("after_owner_subject_id")
                                                .and_then(Value::as_str)
                                                .and_then(|s| s.parse::<SubjectId>().ok()),
                                            orig_qty: mv
                                                .get("quantity")
                                                .and_then(Value::as_i64)
                                                .unwrap_or(0),
                                            orig_char: mv
                                                .get("before_character_id")
                                                .and_then(Value::as_str)
                                                .and_then(|s| CharacterId::new(s).ok()),
                                            orig_container: mv
                                                .get("before_container_id")
                                                .and_then(Value::as_str)
                                                .and_then(|s| ContainerId::new(s).ok())
                                                .unwrap_or_else(|| {
                                                    self.engine
                                                        .config
                                                        .default_trade_receive_container
                                                        .clone()
                                                }),
                                        });
                                    }
                                }
                            }
                        }
                    }

                    // 1. Lock all involved items in ascending `instance_id` order.
                    let move_ids: Vec<InstanceId> =
                        item_moves.iter().map(|m| m.instance_id).collect();
                    let locked_items = self
                        .engine
                        .lock_items_ordered_in_tx(&mut tx, realm_id, &move_ids)
                        .await?;

                    // Resolve subject_id -> external_account_id for original owners.
                    let mut subj_to_account: BTreeMap<SubjectId, Option<AccountId>> =
                        BTreeMap::new();
                    let subj_uuids: Vec<Uuid> = item_moves
                        .iter()
                        .filter_map(|m| m.orig_subj.map(SubjectId::as_uuid))
                        .collect();
                    if !subj_uuids.is_empty() {
                        let s_sql = self.engine.sql(
                            "SELECT subject_id, external_account_id FROM {{S}}.subject_identities \
                             WHERE realm_id = $1 AND subject_id = ANY($2)",
                        );
                        for r in sqlx::query(&s_sql)
                            .bind(realm_id.as_str())
                            .bind(&subj_uuids)
                            .fetch_all(&mut *tx)
                            .await?
                        {
                            let sid = SubjectId::from_uuid(r.try_get("subject_id")?);
                            let ext: Option<String> = r.try_get("external_account_id")?;
                            subj_to_account
                                .insert(sid, ext.map(AccountId::new).transpose()?);
                        }
                    }

                    let mut item_assessments = Vec::new();
                    let mut returnable_items: Vec<(
                        InstanceId,
                        AccountId,
                        Option<CharacterId>,
                        ContainerId,
                    )> = Vec::new();
                    let mut taint_candidates = Vec::new();
                    let mut blocking_reasons = Vec::new();

                    for m in &item_moves {
                        match locked_items.get(&m.instance_id) {
                            None => {
                                blocking_reasons
                                    .push(format!("item {} was burned or merged away", m.instance_id));
                                item_assessments.push(RollbackItemAssessment {
                                    instance_id: m.instance_id,
                                    original_owner_subject: m.orig_subj,
                                    current_owner_subject: None,
                                    status: RollbackItemStatus::BurnedOrMissing,
                                });
                            }
                            Some(live) => {
                                let live_subj = self
                                    .engine
                                    .ensure_subject_in_tx(&mut tx, realm_id, &live.account_id, now)
                                    .await?;
                                if live.active_lock_at(now).is_some() {
                                    blocking_reasons
                                        .push(format!("item {} is currently locked", m.instance_id));
                                    item_assessments.push(RollbackItemAssessment {
                                        instance_id: m.instance_id,
                                        original_owner_subject: m.orig_subj,
                                        current_owner_subject: Some(live_subj),
                                        status: RollbackItemStatus::Locked,
                                    });
                                    taint_candidates.push(m.instance_id);
                                } else if Some(live_subj) != m.expected_post_subj {
                                    blocking_reasons.push(format!(
                                        "item {} moved downstream to a third party",
                                        m.instance_id
                                    ));
                                    item_assessments.push(RollbackItemAssessment {
                                        instance_id: m.instance_id,
                                        original_owner_subject: m.orig_subj,
                                        current_owner_subject: Some(live_subj),
                                        status: RollbackItemStatus::MovedDownstream,
                                    });
                                    taint_candidates.push(m.instance_id);
                                } else if live.quantity != m.orig_qty {
                                    blocking_reasons.push(format!(
                                        "item {} stack quantity changed downstream",
                                        m.instance_id
                                    ));
                                    item_assessments.push(RollbackItemAssessment {
                                        instance_id: m.instance_id,
                                        original_owner_subject: m.orig_subj,
                                        current_owner_subject: Some(live_subj),
                                        status: RollbackItemStatus::QuantityModified,
                                    });
                                    taint_candidates.push(m.instance_id);
                                } else if let Some(Some(orig_acc)) =
                                    m.orig_subj.and_then(|s| subj_to_account.get(&s))
                                {
                                    returnable_items.push((
                                        m.instance_id,
                                        orig_acc.clone(),
                                        m.orig_char.clone(),
                                        m.orig_container.clone(),
                                    ));
                                    item_assessments.push(RollbackItemAssessment {
                                        instance_id: m.instance_id,
                                        original_owner_subject: m.orig_subj,
                                        current_owner_subject: Some(live_subj),
                                        status: RollbackItemStatus::CleanReturnable,
                                    });
                                } else {
                                    blocking_reasons.push(format!(
                                        "original owner for item {} was anonymized",
                                        m.instance_id
                                    ));
                                    item_assessments.push(RollbackItemAssessment {
                                        instance_id: m.instance_id,
                                        original_owner_subject: m.orig_subj,
                                        current_owner_subject: Some(live_subj),
                                        status: RollbackItemStatus::MovedDownstream,
                                    });
                                    taint_candidates.push(m.instance_id);
                                }
                            }
                        }
                    }

                    // 2. Build currency reversals — for TradeCommitted and AuctionBuyout/AuctionExpired
                    // we reverse directly between buyer/seller/tax/payout accounts without re-funding
                    // closed trade/bid/deposit escrow accounts (preserving global escrow invariants!).
                    let mut raw_reversals: Vec<(CurrencyId, String, i64)> = Vec::new();
                    let mut acct_keys: BTreeSet<String> = BTreeSet::new();
                    let mut listings_to_clear_payout: Vec<ListingId> = Vec::new();
                    let mut handled_structured_currency = false;

                    for r in &ev_rows {
                        let ev_type: String = r.try_get("event_type")?;
                        let after: Option<Value> = r.try_get("state_after")?;
                        if ev_type == EventType::TradeCommitted.as_str()
                            && let Some(arr) = after
                                .as_ref()
                                .and_then(|a| a.get("currency_transfers"))
                                .and_then(Value::as_array)
                        {
                            handled_structured_currency = true;
                            for tr in arr {
                                if let (Some(c_str), Some(from_k), Some(to_k), Some(amt)) = (
                                    tr.get("currency_id").and_then(Value::as_str),
                                    tr.get("from_account_key").and_then(Value::as_str),
                                    tr.get("to_account_key").and_then(Value::as_str),
                                    tr.get("amount").and_then(Value::as_i64),
                                ) && amt > 0
                                    && let Ok(cur_id) = CurrencyId::new(c_str)
                                {
                                    acct_keys.insert(to_k.to_string());
                                    acct_keys.insert(from_k.to_string());
                                    raw_reversals.push((cur_id.clone(), to_k.to_string(), -amt));
                                    raw_reversals.push((cur_id, from_k.to_string(), amt));
                                }
                            }
                        } else if (ev_type == EventType::AuctionBuyout.as_str()
                            || ev_type == EventType::AuctionExpired.as_str())
                            && let Some(a) = &after
                            && let Some(c_str) = a.get("currency_id").and_then(Value::as_str)
                            && let Ok(cur_id) = CurrencyId::new(c_str)
                            && let Some(buyer_legs) =
                                a.get("buyer_payment_legs").and_then(Value::as_array)
                        {
                            handled_structured_currency = true;
                            let lid_opt = a
                                .get("listing")
                                .and_then(|l| l.get("listing_id"))
                                .and_then(Value::as_str)
                                .and_then(|s| s.parse::<ListingId>().ok());
                            for leg in buyer_legs {
                                if let (Some(k), Some(amt)) = (
                                    leg.get("account_key").and_then(Value::as_str),
                                    leg.get("amount").and_then(Value::as_i64),
                                ) && amt > 0
                                {
                                    acct_keys.insert(k.to_string());
                                    raw_reversals.push((cur_id.clone(), k.to_string(), amt));
                                }
                            }
                            let tax_burned =
                                a.get("tax_burned").and_then(Value::as_i64).unwrap_or(0);
                            if tax_burned > 0
                                && let Some(tk) = a.get("tax_sink_key").and_then(Value::as_str)
                            {
                                acct_keys.insert(tk.to_string());
                                raw_reversals.push((cur_id.clone(), tk.to_string(), -tax_burned));
                            }
                            let seller_net = a
                                .get("seller_net_payout")
                                .and_then(Value::as_i64)
                                .unwrap_or(0);
                            if seller_net > 0 {
                                let live_held = lid_opt
                                    .and_then(|lid| locked_listing_payout_status.get(&lid))
                                    .is_some_and(|&st| st == PayoutStatus::Held);
                                if live_held
                                    && let Some(lid) = lid_opt
                                    && let Some(pk) =
                                        a.get("payout_escrow_key").and_then(Value::as_str)
                                {
                                    acct_keys.insert(pk.to_string());
                                    raw_reversals.push((
                                        cur_id.clone(),
                                        pk.to_string(),
                                        -seller_net,
                                    ));
                                    listings_to_clear_payout.push(lid);
                                } else if let Some(s_legs) =
                                    a.get("seller_payout_legs").and_then(Value::as_array)
                                {
                                    for leg in s_legs {
                                        if let (Some(k), Some(amt)) = (
                                            leg.get("account_key").and_then(Value::as_str),
                                            leg.get("amount").and_then(Value::as_i64),
                                        ) && amt > 0
                                        {
                                            acct_keys.insert(k.to_string());
                                            raw_reversals.push((
                                                cur_id.clone(),
                                                k.to_string(),
                                                -amt,
                                            ));
                                        }
                                    }
                                }
                            }
                        }
                    }

                    if !handled_structured_currency {
                        for r in &le_rows {
                            let cur = CurrencyId::new(r.try_get::<String, _>("currency_id")?)?;
                            let key: String = r.try_get("account_key")?;
                            let delta: i64 = r.try_get("delta")?;
                            let rev = delta.checked_neg().ok_or_else(|| EconomyError::Overflow {
                                context: "rollback_negate_delta".to_string(),
                            })?;
                            acct_keys.insert(key.clone());
                            raw_reversals.push((cur, key, rev));
                        }
                    }

                    let mut locked_accts: BTreeMap<String, CurrencyAccount> = BTreeMap::new();
                    if !acct_keys.is_empty() {
                        let sorted_keys: Vec<String> = acct_keys.into_iter().collect();
                        let lock_sql = self.engine.sql(
                            "SELECT account_key, realm_id, account_id, character_id, currency_id, bucket, \
                                    expires_at, balance, allow_negative, version \
                             FROM {{S}}.currency_accounts \
                             WHERE account_key = ANY($1) ORDER BY account_key ASC FOR UPDATE",
                        );
                        for r in sqlx::query(&lock_sql)
                            .bind(&sorted_keys)
                            .fetch_all(&mut *tx)
                            .await?
                        {
                            let acc = decode_currency_row(&r)?;
                            locked_accts.insert(acc.account_key.clone(), acc);
                        }
                    }

                    // Aggregate net reversal per account to check negative-balance impact.
                    let mut net_rev_by_key: BTreeMap<String, i64> = BTreeMap::new();
                    for (_, key, rev) in &raw_reversals {
                        let e = net_rev_by_key.entry(key.clone()).or_insert(0);
                        *e += *rev;
                    }

                    let mut currency_reversals = Vec::new();
                    let mut postings_by_currency: BTreeMap<CurrencyId, Vec<CurrencyPosting>> =
                        BTreeMap::new();
                    for (cur, key, rev) in raw_reversals {
                        let net_rev = net_rev_by_key.get(&key).copied().unwrap_or(rev);
                        let would_go_neg = locked_accts
                            .get(&key)
                            .is_some_and(|a| !a.allow_negative && (a.balance + net_rev) < 0);
                        if would_go_neg {
                            blocking_reasons.push(format!(
                                "reversing {net_rev} on `{key}` would create negative balance"
                            ));
                        }
                        currency_reversals.push(RollbackCurrencyDelta {
                            account_key: key.clone(),
                            currency_id: cur.clone(),
                            reversal_delta: rev,
                            would_go_negative: would_go_neg,
                        });
                        postings_by_currency
                            .entry(cur)
                            .or_default()
                            .push(CurrencyPosting {
                                account_key: key,
                                delta: rev,
                            });
                    }

                    if mode == RollbackMode::DryRun {
                        tx.commit().await?;
                        return Ok(RollbackReport {
                            target_tx_id,
                            rollback_tx_id: None,
                            mode,
                            executed: false,
                            items: item_assessments,
                            currency_reversals,
                            tainted_items: Vec::new(),
                            blocking_reasons,
                        });
                    }

                    if mode == RollbackMode::Strict && !blocking_reasons.is_empty() {
                        return Err(TxFailure::Domain(EconomyError::RollbackBlocked {
                            tx_id: target_tx_id,
                            reason: blocking_reasons.join("; "),
                        }));
                    }

                    let rollback_tx_id = TxId::new_v7(now);

                    // Enable debt on accounts that would go negative in Compensating mode.
                    if mode == RollbackMode::Compensating {
                        let enable_debt = self.engine.sql(
                            "UPDATE {{S}}.currency_accounts SET allow_negative = TRUE WHERE account_key = $1",
                        );
                        for delta in &currency_reversals {
                            if delta.would_go_negative {
                                sqlx::query(&enable_debt)
                                    .bind(&delta.account_key)
                                    .execute(&mut *tx)
                                    .await?;
                                if let Some(acc) = locked_accts.get_mut(&delta.account_key) {
                                    acc.allow_negative = true;
                                }
                            }
                        }
                    }

                    let batches: Vec<(CurrencyId, Vec<CurrencyPosting>)> = postings_by_currency
                        .into_iter()
                        .filter(|(_, p)| p.len() >= 2)
                        .collect();
                    self.engine
                        .apply_postings_on_locked_in_tx(
                            &mut tx,
                            realm_id,
                            rollback_tx_id,
                            &batches,
                            &locked_accts,
                            now,
                        )
                        .await?;

                    if !listings_to_clear_payout.is_empty() {
                        let clr_listing = self.engine.sql(
                            "UPDATE {{S}}.auction_listings \
                             SET payout_status = 'none', payout_hold_until = NULL, payout_amount = 0, \
                                 version = version + 1 \
                             WHERE listing_id = $1",
                        );
                        let del_legs = self.engine.sql(
                            "DELETE FROM {{S}}.auction_escrow_legs \
                             WHERE listing_id = $1 AND escrow_kind = 'payout'",
                        );
                        for lid in listings_to_clear_payout {
                            sqlx::query(&clr_listing)
                                .bind(lid.as_uuid())
                                .execute(&mut *tx)
                                .await?;
                            sqlx::query(&del_legs)
                                .bind(lid.as_uuid())
                                .execute(&mut *tx)
                                .await?;
                        }
                    }

                    let mut entity_refs =
                        vec![EntityRef::new(EntityType::Account, ctx.operator_id.to_string())];
                    let ret_sql = self.engine.sql(
                        "UPDATE {{S}}.item_instances \
                         SET account_id = $2, character_id = $3, container_id = $4, version = version + 1 \
                         WHERE instance_id = $1",
                    );
                    for (iid, orig_acc, orig_char, orig_container) in returnable_items {
                        sqlx::query(&ret_sql)
                            .bind(iid.as_uuid())
                            .bind(orig_acc.as_str())
                            .bind(orig_char.as_ref().map(CharacterId::as_str))
                            .bind(orig_container.as_str())
                            .execute(&mut *tx)
                            .await?;
                        entity_refs.push(EntityRef::new(EntityType::Item, iid.to_string()));
                    }

                    let mut tainted_items = Vec::new();
                    if mode == RollbackMode::Compensating {
                        let taint_sql = self.engine.sql(
                            "UPDATE {{S}}.item_instances \
                             SET metadata = $2, version = version + 1 \
                             WHERE instance_id = $1",
                        );
                        for iid in taint_candidates {
                            if let Some(live) = locked_items.get(&iid) {
                                let patched = apply_merge_patch(
                                    &live.metadata,
                                    &json!({ "tainted": true, "tainted_by_tx": target_tx_id }),
                                );
                                sqlx::query(&taint_sql)
                                    .bind(iid.as_uuid())
                                    .bind(&patched)
                                    .execute(&mut *tx)
                                    .await?;
                                tainted_items.push(iid);
                                entity_refs.push(EntityRef::new(EntityType::Item, iid.to_string()));
                            }
                        }
                    }

                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            rollback_tx_id,
                            corr,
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
                                "tainted_items": &tainted_items,
                                "currency_reversals": &currency_reversals,
                            })),
                            &entity_refs,
                            now,
                        )
                        .await?;

                    let report = RollbackReport {
                        target_tx_id,
                        rollback_tx_id: Some(rollback_tx_id),
                        mode,
                        executed: true,
                        items: item_assessments,
                        currency_reversals,
                        tainted_items,
                        blocking_reasons,
                    };
                    self.engine
                        .complete_idempotency(&mut tx, realm_id, idempotency_key, &report)
                        .await?;
                    tx.commit().await?;
                    Ok(report)
                }
            })
            .await
    }

    /// Patch-day hook clearing stale market baselines for `template_ids` and marking them
    /// `'unpriced'` until `now + discovery_window` so price-asymmetry RMT rules do not false-positive
    /// after balance changes or seasonal events.
    pub async fn reset_market_baseline(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        template_ids: &[TemplateId],
        discovery_window: Duration,
    ) -> Result<u64> {
        if template_ids.is_empty() {
            return Err(EconomyError::InvalidInput {
                field: "template_ids".to_string(),
                reason: "must supply at least one template_id".to_string(),
            });
        }
        let corr = self.engine.new_correlation_id();
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_tx().await?;
                let discovery_until = now + discovery_window;
                let tpls: Vec<&str> = template_ids.iter().map(TemplateId::as_str).collect();

                let upd = self.engine.sql(
                    "UPDATE {{S}}.market_price_baselines \
                     SET short_median_price = NULL, short_sample_size = 0, short_unique_buyers = 0, \
                         med_median_price = NULL, med_sample_size = 0, med_unique_buyers = 0, \
                         confidence_level = 'unpriced', discovery_until = $3, updated_at = $4 \
                     WHERE realm_id = $1 AND template_id = ANY($2)",
                );
                let updated = sqlx::query(&upd)
                    .bind(realm_id.as_str())
                    .bind(&tpls)
                    .bind(discovery_until)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?
                    .rows_affected();

                // Also insert default unpriced rows for any template without a baseline yet so
                // discovery_until is strictly honored during the patch window.
                let ins = self.engine.sql(
                    "INSERT INTO {{S}}.market_price_baselines \
                     (realm_id, template_id, valuation_bucket, currency_id, confidence_level, discovery_until, updated_at) \
                     SELECT $1, t, 'default', 'gold', 'unpriced', $3, $4 \
                     FROM UNNEST($2::TEXT[]) AS u(t) \
                     ON CONFLICT (realm_id, template_id, valuation_bucket, currency_id) DO UPDATE \
                     SET confidence_level = 'unpriced', discovery_until = EXCLUDED.discovery_until, updated_at = EXCLUDED.updated_at",
                );
                sqlx::query(&ins)
                    .bind(realm_id.as_str())
                    .bind(&tpls)
                    .bind(discovery_until)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;

                let tx_id = TxId::new_v7(now);
                let refs: Vec<EntityRef> = template_ids
                    .iter()
                    .map(|t| EntityRef::new(EntityType::Template, t.to_string()))
                    .collect();
                self.engine
                    .append_event_in_tx(
                        &mut tx,
                        realm_id,
                        tx_id,
                        corr,
                        None,
                        None,
                        Some(ctx.operator_id.as_str()),
                        None,
                        EventSource::GmCli,
                        EventType::MarketBaselineReset,
                        Some(&ctx.reason),
                        None,
                        Some(json!({
                            "template_ids": template_ids,
                            "discovery_until": discovery_until,
                        })),
                        &refs,
                        now,
                    )
                    .await?;
                tx.commit().await?;
                Ok(updated)
            })
            .await
    }
}

impl SweeperOps<'_> {
    /// Detaches weekly partitions on `ledger_entries`, `economy_event_log`, and `event_entity_refs`
    /// whose upper time bound is at or before `now - retention_days`, coordinated via a schema-scoped
    /// advisory lock. Detached tables can be exported to Parquet/S3 and dropped with zero vacuum bloat.
    pub async fn detach_expired_partitions(&self, retention_days: i64) -> Result<Vec<String>> {
        if retention_days < 0 {
            return Err(EconomyError::InvalidInput {
                field: "retention_days".to_string(),
                reason: "retention_days must be >= 0".to_string(),
            });
        }
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_tx().await?;
                let key = advisory_lock_key(&self.engine.config.schema, "partition_archival");
                let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
                    .bind(key)
                    .fetch_one(&mut *tx)
                    .await?;
                if !acquired {
                    tx.commit().await?;
                    return Ok(Vec::new());
                }

                let cutoff = now - Duration::days(retention_days);
                let sql = self
                    .engine
                    .sql("SELECT {{S}}.detach_expired_partitions($1)");
                let detached: Vec<String> = sqlx::query_scalar(&sql)
                    .bind(cutoff)
                    .fetch_one(&mut *tx)
                    .await?;
                tx.commit().await?;
                Ok(detached)
            })
            .await
    }
}
