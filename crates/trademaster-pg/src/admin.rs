//! Audited privileged admin API (`AdminOps`) requiring mandatory `operator_id` and `reason`.
//!
//! All player references written to immutable ledger/event tables are pseudonymized to opaque
//! GDPR `SubjectId`s, invariant verification runs purely in SQL inside `REPEATABLE READ READ ONLY`,
//! and balance checkpoints execute snapshot-consistently under a schema-scoped advisory lock.

use crate::PgEconomy;
use crate::config::ClockSource;
use crate::error::map_sqlx_error;
use crate::internal::{IdempotencyClaim, TxFailure};
use crate::migrate::advisory_lock_key;
use crate::player::PgCurrencyTransferResult;
use chrono::{DateTime, Utc};
use rand::Rng;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::Row;
use std::collections::BTreeMap;
use trademaster_domain::invariants::InvariantViolation;
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, CharacterId, ContainerId, CurrencyBucket, CurrencyId,
    CurrencyPosting, EconomyError, EntityRef, EntityType, EventSource, EventType, IdempotencyKey,
    InstanceId, InvariantReport, ItemInstance, ListingId, LockKind, RealmId, Result, SubjectId,
    SubjectIdentity, TemplateId, TemplateRule, TradeId, TxId, canonical_request_hash,
    item_event_snapshot, player_currency_account_key, system_sink_stripe,
    validate_new_or_growing_stack, validate_split_or_consume,
};
use uuid::Uuid;

#[derive(Default, Clone, Copy)]
struct LedgerAggregate {
    sum: i64,
    max_ts: Option<DateTime<Utc>>,
}

/// Saved periodic balance checkpoint row written under `REPEATABLE READ`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BalanceCheckpoint {
    /// Checkpoint UUIDv7 identifier.
    pub checkpoint_id: Uuid,
    /// Realm scope.
    pub realm_id: RealmId,
    /// Currency audited.
    pub currency_id: CurrencyId,
    /// Snapshot cutoff timestamp matching the exact ledger entries summed.
    pub cutoff_at: DateTime<Utc>,
    /// Net sum across all accounts (must be `0`).
    pub net_account_sum: i64,
    /// Net sum across all ledger entries in the same snapshot (must be `0`).
    pub net_ledger_sum: i64,
    /// Number of currency accounts summed.
    pub accounts_checked: i32,
}

/// Privileged admin operations handle (`economy.admin()`).
pub struct AdminOps<'a> {
    pub(crate) engine: &'a PgEconomy,
}

impl AdminOps<'_> {
    /// Mints a new item stack into an account/container with audited operator attribution.
    #[allow(clippy::too_many_arguments)]
    pub async fn mint_item(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        template_id: &TemplateId,
        account_id: &AccountId,
        character_id: Option<&CharacterId>,
        container_id: &ContainerId,
        quantity: i64,
        binding_policy: BindingPolicy,
        metadata: Value,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ItemInstance> {
        let req_hash = canonical_request_hash(
            "admin_mint_item",
            &json!({
                "realm_id": realm_id, "template_id": template_id, "account_id": account_id,
                "character_id": character_id, "container_id": container_id, "quantity": quantity,
                "binding_policy": binding_policy, "metadata": &metadata
            }),
        )?;
        let corr = self.engine.new_correlation_id();

        self.engine
            .execute_with_retries(|_| {
                let req_hash = req_hash.clone();
                let metadata = metadata.clone();
                async move {
                    let (mut tx, now) = self.engine.begin_tx().await?;
                    if let IdempotencyClaim::Replay(cached) = self
                        .engine
                        .claim_idempotency::<ItemInstance>(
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

                    let rule = self
                        .engine
                        .load_template_rule_in_tx(&mut tx, realm_id, template_id)
                        .await?;
                    validate_new_or_growing_stack(rule.as_ref(), quantity, true)?;
                    let effective_binding = match &rule {
                        Some(r) => binding_policy.stricter(r.binding_policy),
                        None => binding_policy,
                    };

                    let instance_id = InstanceId::new_v7(now);
                    let item = ItemInstance {
                        instance_id,
                        realm_id: realm_id.clone(),
                        template_id: template_id.clone(),
                        account_id: account_id.clone(),
                        character_id: character_id.cloned(),
                        container_id: container_id.clone(),
                        quantity,
                        binding_policy: effective_binding,
                        lock: None,
                        version: 1,
                        metadata: metadata.clone(),
                    };

                    let insert_sql = self.engine.sql(
                        "INSERT INTO {{S}}.item_instances \
                         (instance_id, realm_id, template_id, account_id, character_id, container_id, \
                          quantity, binding_policy, lock_kind, lock_ref, lock_expires_at, version, metadata) \
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULL, NULL, NULL, 1, $9)",
                    );
                    sqlx::query(&insert_sql)
                        .bind(instance_id.as_uuid())
                        .bind(realm_id.as_str())
                        .bind(template_id.as_str())
                        .bind(account_id.as_str())
                        .bind(character_id.map(CharacterId::as_str))
                        .bind(container_id.as_str())
                        .bind(quantity)
                        .bind(effective_binding.as_str())
                        .bind(&metadata)
                        .execute(&mut *tx)
                        .await?;

                    let subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, account_id, now)
                        .await?;
                    let tx_id = TxId::new_v7(now);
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
                            EventType::ItemMinted,
                            Some(&ctx.reason),
                            None,
                            Some(item_event_snapshot(&item, subj)),
                            &[
                                EntityRef::new(EntityType::Item, instance_id.to_string()),
                                EntityRef::new(EntityType::Account, subj.to_string()),
                            ],
                            now,
                        )
                        .await?;

                    self.engine
                        .complete_idempotency(&mut tx, realm_id, idempotency_key, &item)
                        .await?;
                    tx.commit().await?;
                    Ok(item)
                }
            })
            .await
    }

    /// Burns part or all of an unlocked item stack (grandfathered/retired stacks remain burnable).
    pub async fn burn_item(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        instance_id: InstanceId,
        quantity: i64,
        idempotency_key: &IdempotencyKey,
    ) -> Result<Option<ItemInstance>> {
        let req_hash = canonical_request_hash(
            "admin_burn_item",
            &json!({ "realm_id": realm_id, "instance_id": instance_id, "quantity": quantity }),
        )?;
        let corr = self.engine.new_correlation_id();

        self.engine
            .execute_with_retries(|_| {
                let req_hash = req_hash.clone();
                async move {
                    let (mut tx, now) = self.engine.begin_tx().await?;
                    if let IdempotencyClaim::Replay(cached) = self
                        .engine
                        .claim_idempotency::<Option<ItemInstance>>(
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

                    let mut items = self
                        .engine
                        .lock_items_ordered_in_tx(&mut tx, realm_id, &[instance_id])
                        .await?;
                    let item = items
                        .remove(&instance_id)
                        .ok_or_else(|| EconomyError::NotFound {
                            entity_type: "item".to_string(),
                            entity_id: instance_id.to_string(),
                        })?;
                    item.ensure_unlocked(now)?;
                    let remaining =
                        validate_split_or_consume(instance_id, item.quantity, quantity, true)?;
                    let subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, &item.account_id, now)
                        .await?;
                    let tx_id = TxId::new_v7(now);
                    self.engine
                        .emit_lazy_unlock_if_expired_in_tx(&mut tx, &item, subj, tx_id, corr, now)
                        .await?;
                    let before = Some(item_event_snapshot(&item, subj));

                    let result = if remaining == 0 {
                        let del = self
                            .engine
                            .sql("DELETE FROM {{S}}.item_instances WHERE instance_id = $1");
                        sqlx::query(&del)
                            .bind(instance_id.as_uuid())
                            .execute(&mut *tx)
                            .await?;
                        None
                    } else {
                        let upd = self.engine.sql(
                            "UPDATE {{S}}.item_instances \
                             SET quantity = $2, lock_kind = NULL, lock_ref = NULL, lock_expires_at = NULL, version = version + 1 \
                             WHERE instance_id = $1",
                        );
                        sqlx::query(&upd)
                            .bind(instance_id.as_uuid())
                            .bind(remaining)
                            .execute(&mut *tx)
                            .await?;
                        let mut updated = item;
                        updated.quantity = remaining;
                        updated.lock = None;
                        updated.version += 1;
                        Some(updated)
                    };

                    let after = result.as_ref().map(|it| item_event_snapshot(it, subj));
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
                            EventType::ItemBurned,
                            Some(&ctx.reason),
                            before,
                            after,
                            &[
                                EntityRef::new(EntityType::Item, instance_id.to_string()),
                                EntityRef::new(EntityType::Account, subj.to_string()),
                            ],
                            now,
                        )
                        .await?;

                    self.engine
                        .complete_idempotency(&mut tx, realm_id, idempotency_key, &result)
                        .await?;
                    tx.commit().await?;
                    Ok(result)
                }
            })
            .await
    }

    /// Grants currency into a paid/free/promo_expiring bucket via a striped system mint account,
    /// keying the player currency account by opaque GDPR `SubjectId`.
    #[allow(clippy::too_many_arguments)]
    pub async fn grant_currency(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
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
            "admin_grant_currency",
            &json!({
                "realm_id": realm_id, "account_id": account_id, "character_id": character_id,
                "currency_id": currency_id, "bucket": bucket, "expires_at": expires_at, "amount": amount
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

    /// Force-unlocks a custom-locked item (refuses open trade locks so trade escrow never breaks).
    pub async fn force_unlock_item(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        instance_id: InstanceId,
    ) -> Result<ItemInstance> {
        let corr = self.engine.new_correlation_id();
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_tx().await?;
                let mut items = self
                    .engine
                    .lock_items_ordered_in_tx(&mut tx, realm_id, &[instance_id])
                    .await?;
                let item = items
                    .remove(&instance_id)
                    .ok_or_else(|| EconomyError::NotFound {
                        entity_type: "item".to_string(),
                        entity_id: instance_id.to_string(),
                    })?;
                if let Some(lock) = &item.lock
                    && (lock.kind == LockKind::Trade || lock.kind == LockKind::Auction)
                {
                    return Err(TxFailure::Domain(EconomyError::InvalidInput {
                        field: "instance_id".to_string(),
                        reason:
                            "cannot force_unlock an item locked in an open trade or active auction; cancel it instead"
                                .to_string(),
                    }));
                }

                let upd = self.engine.sql(
                    "UPDATE {{S}}.item_instances \
                     SET lock_kind = NULL, lock_ref = NULL, lock_expires_at = NULL, version = version + 1 \
                     WHERE instance_id = $1",
                );
                sqlx::query(&upd)
                    .bind(instance_id.as_uuid())
                    .execute(&mut *tx)
                    .await?;

                let subj = self
                    .engine
                    .ensure_subject_in_tx(&mut tx, realm_id, &item.account_id, now)
                    .await?;
                let mut updated = item;
                updated.lock = None;
                updated.version += 1;
                let tx_id = TxId::new_v7(now);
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
                        EventType::ItemUnlocked,
                        Some(&ctx.reason),
                        None,
                        Some(item_event_snapshot(&updated, subj)),
                        &[
                            EntityRef::new(EntityType::Item, instance_id.to_string()),
                            EntityRef::new(EntityType::Account, subj.to_string()),
                        ],
                        now,
                    )
                    .await?;
                tx.commit().await?;
                Ok(updated)
            })
            .await
    }

    /// Sets or updates a live-patch template rule (`max_stack_size`, `binding_policy`, `retired`, `frozen`).
    pub async fn set_template_rule(&self, ctx: &AdminContext, rule: &TemplateRule) -> Result<()> {
        if rule.max_stack_size <= 0 {
            return Err(EconomyError::InvalidInput {
                field: "max_stack_size".to_string(),
                reason: "max_stack_size must be >= 1".to_string(),
            });
        }
        let corr = self.engine.new_correlation_id();
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_tx().await?;
                let sql = self.engine.sql(
                    "INSERT INTO {{S}}.template_rules \
                     (realm_id, template_id, max_stack_size, binding_policy, retired, frozen, updated_at) \
                     VALUES ($1, $2, $3, $4, $5, $6, $7) \
                     ON CONFLICT (realm_id, template_id) DO UPDATE \
                     SET max_stack_size = EXCLUDED.max_stack_size, \
                         binding_policy = EXCLUDED.binding_policy, \
                         retired = EXCLUDED.retired, \
                         frozen = EXCLUDED.frozen, \
                         updated_at = EXCLUDED.updated_at",
                );
                sqlx::query(&sql)
                    .bind(rule.realm_id.as_str())
                    .bind(rule.template_id.as_str())
                    .bind(rule.max_stack_size)
                    .bind(rule.binding_policy.as_str())
                    .bind(rule.retired)
                    .bind(rule.frozen)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;

                let tx_id = TxId::new_v7(now);
                self.engine
                    .append_event_in_tx(
                        &mut tx,
                        &rule.realm_id,
                        tx_id,
                        corr,
                        None,
                        None,
                        Some(ctx.operator_id.as_str()),
                        None,
                        EventSource::GmCli,
                        EventType::TemplateRuleUpdated,
                        Some(&ctx.reason),
                        None,
                        serde_json::to_value(rule).ok(),
                        &[EntityRef::new(
                            EntityType::Template,
                            rule.template_id.to_string(),
                        )],
                        now,
                    )
                    .await?;
                tx.commit().await?;
                Ok(())
            })
            .await
    }

    /// Pauses or unpauses all P2P trading for `realm_id`.
    pub async fn set_trading_paused(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        paused: bool,
    ) -> Result<()> {
        let corr = self.engine.new_correlation_id();
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_tx().await?;
                let reason = paused.then_some(ctx.reason.as_str());
                let sql = self.engine.sql(
                    "INSERT INTO {{S}}.circuit_breakers (realm_id, trading_paused_reason, auctions_paused_reason, updated_at) \
                     VALUES ($1, $2, NULL, $3) \
                     ON CONFLICT (realm_id) DO UPDATE \
                     SET trading_paused_reason = EXCLUDED.trading_paused_reason, updated_at = EXCLUDED.updated_at",
                );
                sqlx::query(&sql)
                    .bind(realm_id.as_str())
                    .bind(reason)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;

                let tx_id = TxId::new_v7(now);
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
                        EventType::CircuitBreakerUpdated,
                        Some(&ctx.reason),
                        None,
                        Some(json!({ "trading_paused": paused })),
                        &[EntityRef::new(EntityType::Account, ctx.operator_id.to_string())],
                        now,
                    )
                    .await?;
                tx.commit().await?;
                Ok(())
            })
            .await
    }

    /// Pauses or unpauses all auctions for `realm_id`.
    pub async fn set_auctions_paused(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        paused: bool,
    ) -> Result<()> {
        let corr = self.engine.new_correlation_id();
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_tx().await?;
                let reason = paused.then_some(ctx.reason.as_str());
                let sql = self.engine.sql(
                    "INSERT INTO {{S}}.circuit_breakers (realm_id, trading_paused_reason, auctions_paused_reason, updated_at) \
                     VALUES ($1, NULL, $2, $3) \
                     ON CONFLICT (realm_id) DO UPDATE \
                     SET auctions_paused_reason = EXCLUDED.auctions_paused_reason, updated_at = EXCLUDED.updated_at",
                );
                sqlx::query(&sql)
                    .bind(realm_id.as_str())
                    .bind(reason)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;

                let tx_id = TxId::new_v7(now);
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
                        EventType::CircuitBreakerUpdated,
                        Some(&ctx.reason),
                        None,
                        Some(json!({ "auctions_paused": paused })),
                        &[EntityRef::new(EntityType::Account, ctx.operator_id.to_string())],
                        now,
                    )
                    .await?;
                tx.commit().await?;
                Ok(())
            })
            .await
    }

    /// Quarantines or unquarantines an account from outbound transfers and trading.
    pub async fn set_account_quarantine(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        account_id: &AccountId,
        quarantined: bool,
    ) -> Result<()> {
        let corr = self.engine.new_correlation_id();
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_tx().await?;
                if quarantined {
                    let sql = self.engine.sql(
                        "INSERT INTO {{S}}.quarantined_accounts (realm_id, account_id, reason, quarantined_at) \
                         VALUES ($1, $2, $3, $4) \
                         ON CONFLICT (realm_id, account_id) DO UPDATE \
                         SET reason = EXCLUDED.reason, quarantined_at = EXCLUDED.quarantined_at",
                    );
                    sqlx::query(&sql)
                        .bind(realm_id.as_str())
                        .bind(account_id.as_str())
                        .bind(&ctx.reason)
                        .bind(now)
                        .execute(&mut *tx)
                        .await?;
                } else {
                    let sql = self.engine.sql(
                        "DELETE FROM {{S}}.quarantined_accounts WHERE realm_id = $1 AND account_id = $2",
                    );
                    sqlx::query(&sql)
                        .bind(realm_id.as_str())
                        .bind(account_id.as_str())
                        .execute(&mut *tx)
                        .await?;
                }

                let subj = self
                    .engine
                    .ensure_subject_in_tx(&mut tx, realm_id, account_id, now)
                    .await?;
                let tx_id = TxId::new_v7(now);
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
                        EventType::AccountQuarantined,
                        Some(&ctx.reason),
                        None,
                        Some(json!({ "subject_id": subj, "quarantined": quarantined })),
                        &[EntityRef::new(EntityType::Account, subj.to_string())],
                        now,
                    )
                    .await?;
                tx.commit().await?;
                Ok(())
            })
            .await
    }

    /// Scrubs external player PII in `subject_identities` and redacts matching `rejected_attempts`
    /// without mutating immutable append-only ledger or event log rows.
    pub async fn anonymize_subject(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        account_id: &AccountId,
    ) -> Result<SubjectIdentity> {
        let corr = self.engine.new_correlation_id();
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_tx().await?;
                let sql = self.engine.sql(
                    "UPDATE {{S}}.subject_identities \
                     SET external_account_id = NULL, anonymized_at = $3 \
                     WHERE realm_id = $1 AND external_account_id = $2 \
                     RETURNING subject_id, realm_id, external_account_id, anonymized_at",
                );
                let row = sqlx::query(&sql)
                    .bind(realm_id.as_str())
                    .bind(account_id.as_str())
                    .bind(now)
                    .fetch_optional(&mut *tx)
                    .await?
                    .ok_or_else(|| EconomyError::NotFound {
                        entity_type: "subject".to_string(),
                        entity_id: account_id.to_string(),
                    })?;

                let subject_id = SubjectId::from_uuid(row.try_get("subject_id")?);
                let sid_str = subject_id.to_string();

                // Scrub short-retention mutable rejected_attempts rows referencing this account.
                let scrub_sql = self.engine.sql(
                    "UPDATE {{S}}.rejected_attempts \
                     SET actor_account_id = CASE WHEN actor_account_id = $2 THEN $3 ELSE actor_account_id END, \
                         entity_id = CASE WHEN entity_type = 'account' AND entity_id = $2 THEN $3 ELSE entity_id END, \
                         details = jsonb_build_object('redacted', true, 'error_code', error_code) \
                     WHERE realm_id = $1 \
                       AND ( \
                            actor_account_id = $3 \
                         OR actor_account_id = $2 \
                         OR (entity_type = 'account' AND entity_id IN ($2, $3)) \
                         OR strpos(details::text, $2) > 0 \
                       )",
                );
                sqlx::query(&scrub_sql)
                    .bind(realm_id.as_str())
                    .bind(account_id.as_str())
                    .bind(&sid_str)
                    .execute(&mut *tx)
                    .await?;

                // Scrub external account_id from iap_currency_grants if v2 migration is installed.
                let has_iap: bool = sqlx::query_scalar(&self.engine.sql(
                    "SELECT to_regclass('{{S}}.iap_currency_grants') IS NOT NULL",
                ))
                .fetch_one(&mut *tx)
                .await?;
                if has_iap {
                    let scrub_iap = self.engine.sql(
                        "UPDATE {{S}}.iap_currency_grants \
                         SET account_id = NULL \
                         WHERE realm_id = $1 AND (subject_id = $2 OR account_id = $3)",
                    );
                    sqlx::query(&scrub_iap)
                        .bind(realm_id.as_str())
                        .bind(subject_id.as_uuid())
                        .bind(account_id.as_str())
                        .execute(&mut *tx)
                        .await?;
                }

                let identity = SubjectIdentity {
                    subject_id,
                    realm_id: realm_id.clone(),
                    external_account_id: None,
                    anonymized_at: row.try_get("anonymized_at")?,
                };

                let tx_id = TxId::new_v7(now);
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
                        EventType::SubjectAnonymized,
                        Some(&ctx.reason),
                        None,
                        Some(json!({ "subject_id": subject_id, "anonymized_at": now })),
                        &[EntityRef::new(EntityType::Account, sid_str)],
                        now,
                    )
                    .await?;
                tx.commit().await?;
                Ok(identity)
            })
            .await
    }

    /// Runs a pure SQL-side conservation-of-mass, lock bijection, and escrow audit inside a
    /// `REPEATABLE READ READ ONLY` snapshot (zero full-table transfers into Rust memory).
    pub async fn verify_invariants(&self) -> Result<InvariantReport> {
        let mut tx = self.engine.pool.begin().await.map_err(map_sqlx_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;

        let counts_sql = self.engine.sql(
            "SELECT \
                (SELECT COUNT(*)::BIGINT FROM {{S}}.item_instances) AS items_cnt, \
                (SELECT COUNT(*)::BIGINT FROM {{S}}.currency_accounts) AS accts_cnt, \
                (SELECT COUNT(*)::BIGINT FROM {{S}}.ledger_entries) AS entries_cnt, \
                (SELECT COUNT(*)::BIGINT FROM {{S}}.trade_sessions) AS trades_cnt",
        );
        let counts_row = sqlx::query(&counts_sql)
            .fetch_one(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;
        let items_checked = usize::try_from(
            counts_row
                .try_get::<i64, _>("items_cnt")
                .map_err(map_sqlx_error)?,
        )
        .unwrap_or(0);
        let accounts_checked = usize::try_from(
            counts_row
                .try_get::<i64, _>("accts_cnt")
                .map_err(map_sqlx_error)?,
        )
        .unwrap_or(0);
        let ledger_entries_checked = usize::try_from(
            counts_row
                .try_get::<i64, _>("entries_cnt")
                .map_err(map_sqlx_error)?,
        )
        .unwrap_or(0);
        let trades_checked = usize::try_from(
            counts_row
                .try_get::<i64, _>("trades_cnt")
                .map_err(map_sqlx_error)?,
        )
        .unwrap_or(0);

        let mut violations = Vec::new();

        // 1. Non-positive item quantities.
        for r in sqlx::query(
            &self
                .engine
                .sql("SELECT instance_id, quantity FROM {{S}}.item_instances WHERE quantity <= 0"),
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(map_sqlx_error)?
        {
            violations.push(InvariantViolation::NonPositiveItemQuantity {
                instance_id: InstanceId::from_uuid(
                    r.try_get("instance_id").map_err(map_sqlx_error)?,
                ),
                quantity: r.try_get("quantity").map_err(map_sqlx_error)?,
            });
        }

        // 2. Illegal negative balances on non-debt accounts.
        for r in sqlx::query(&self.engine.sql(
            "SELECT account_key, balance FROM {{S}}.currency_accounts \
             WHERE NOT allow_negative AND balance < 0",
        ))
        .fetch_all(&mut *tx)
        .await
        .map_err(map_sqlx_error)?
        {
            violations.push(InvariantViolation::IllegalNegativeBalance {
                account_key: r.try_get("account_key").map_err(map_sqlx_error)?,
                balance: r.try_get("balance").map_err(map_sqlx_error)?,
            });
        }

        // 3. Global currency account sum == 0 per (realm_id, currency_id).
        for r in sqlx::query(&self.engine.sql(
            "SELECT realm_id, currency_id, SUM(balance)::TEXT AS net_sum \
             FROM {{S}}.currency_accounts \
             GROUP BY realm_id, currency_id \
             HAVING SUM(balance) <> 0",
        ))
        .fetch_all(&mut *tx)
        .await
        .map_err(map_sqlx_error)?
        {
            let net_str: String = r.try_get("net_sum").map_err(map_sqlx_error)?;
            let net_sum = net_str
                .parse::<i128>()
                .map_err(|e| EconomyError::Internal {
                    message: format!("failed to parse SQL SUM(balance) `{net_str}`: {e}"),
                })?;
            violations.push(InvariantViolation::UnbalancedCurrencyAccounts {
                realm_id: RealmId::new(
                    r.try_get::<String, _>("realm_id").map_err(map_sqlx_error)?,
                )?,
                currency_id: CurrencyId::new(
                    r.try_get::<String, _>("currency_id")
                        .map_err(map_sqlx_error)?,
                )?,
                net_sum,
            });
        }

        // 4. Global double-entry ledger entries sum == 0 per (realm_id, currency_id),
        // leveraging verified periodic balance_checkpoints to prune older immutable weekly partitions!
        let mut ledger_prune_week: Option<DateTime<Utc>> = None;
        let cp_rows = sqlx::query(&self.engine.sql(
            "WITH acct_pairs AS ( \
                SELECT DISTINCT realm_id, currency_id FROM {{S}}.currency_accounts \
             ), \
             latest_cp AS ( \
                SELECT DISTINCT ON (realm_id, currency_id) \
                       realm_id, currency_id, cutoff_at, net_ledger_sum \
                FROM {{S}}.balance_checkpoints \
                ORDER BY realm_id, currency_id, cutoff_at DESC, created_at DESC \
             ) \
             SELECT p.realm_id, p.currency_id, c.cutoff_at, c.net_ledger_sum \
             FROM acct_pairs p \
             LEFT JOIN latest_cp c \
               ON c.realm_id = p.realm_id AND c.currency_id = p.currency_id",
        ))
        .fetch_all(&mut *tx)
        .await
        .map_err(map_sqlx_error)?;

        if !cp_rows.is_empty() {
            let mut all_covered_clean = true;
            let mut min_cutoff: Option<DateTime<Utc>> = None;
            for r in &cp_rows {
                let cutoff: Option<DateTime<Utc>> =
                    r.try_get("cutoff_at").map_err(map_sqlx_error)?;
                let net_cp: Option<i64> = r.try_get("net_ledger_sum").map_err(map_sqlx_error)?;
                match (cutoff, net_cp) {
                    (Some(c), Some(0)) => {
                        min_cutoff = Some(match min_cutoff {
                            Some(cur) => cur.min(c),
                            None => c,
                        });
                    }
                    (Some(_), Some(bad)) => {
                        all_covered_clean = false;
                        violations.push(InvariantViolation::UnbalancedLedgerEntries {
                            realm_id: RealmId::new(
                                r.try_get::<String, _>("realm_id").map_err(map_sqlx_error)?,
                            )?,
                            currency_id: CurrencyId::new(
                                r.try_get::<String, _>("currency_id")
                                    .map_err(map_sqlx_error)?,
                            )?,
                            net_sum: i128::from(bad),
                        });
                    }
                    _ => {
                        all_covered_clean = false;
                    }
                }
            }
            if all_covered_clean && let Some(mc) = min_cutoff {
                let week_start: DateTime<Utc> = sqlx::query_scalar(
                    "SELECT date_trunc('week', $1 AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'",
                )
                .bind(mc)
                .fetch_one(&mut *tx)
                .await
                .map_err(map_sqlx_error)?;
                ledger_prune_week = Some(week_start);
            }
        }

        let ledger_check_sql = if ledger_prune_week.is_some() {
            self.engine.sql(
                "SELECT realm_id, currency_id, SUM(delta)::TEXT AS net_sum \
                 FROM {{S}}.ledger_entries \
                 WHERE occurred_at >= $1 \
                 GROUP BY realm_id, currency_id \
                 HAVING SUM(delta) <> 0",
            )
        } else {
            self.engine.sql(
                "SELECT realm_id, currency_id, SUM(delta)::TEXT AS net_sum \
                 FROM {{S}}.ledger_entries \
                 GROUP BY realm_id, currency_id \
                 HAVING SUM(delta) <> 0",
            )
        };
        let mut ledger_q = sqlx::query(&ledger_check_sql);
        if let Some(week_start) = ledger_prune_week {
            ledger_q = ledger_q.bind(week_start);
        }
        for r in ledger_q.fetch_all(&mut *tx).await.map_err(map_sqlx_error)? {
            let net_str: String = r.try_get("net_sum").map_err(map_sqlx_error)?;
            let net_sum = net_str
                .parse::<i128>()
                .map_err(|e| EconomyError::Internal {
                    message: format!("failed to parse SQL SUM(delta) `{net_str}`: {e}"),
                })?;
            violations.push(InvariantViolation::UnbalancedLedgerEntries {
                realm_id: RealmId::new(
                    r.try_get::<String, _>("realm_id").map_err(map_sqlx_error)?,
                )?,
                currency_id: CurrencyId::new(
                    r.try_get::<String, _>("currency_id")
                        .map_err(map_sqlx_error)?,
                )?,
                net_sum,
            });
        }

        // 5. Orphaned trade item locks (item has trade lock not present on an open trade offer).
        for r in sqlx::query(&self.engine.sql(
            "SELECT i.instance_id, COALESCE(i.lock_ref, '') AS lock_ref \
             FROM {{S}}.item_instances i \
             LEFT JOIN {{S}}.trade_sessions t \
               ON t.trade_id::TEXT = i.lock_ref AND t.status = 'open' \
             LEFT JOIN {{S}}.trade_item_offers o \
               ON o.trade_id = t.trade_id AND o.instance_id = i.instance_id \
             WHERE i.lock_kind = 'trade' AND o.instance_id IS NULL",
        ))
        .fetch_all(&mut *tx)
        .await
        .map_err(map_sqlx_error)?
        {
            violations.push(InvariantViolation::OrphanedTradeItemLock {
                instance_id: InstanceId::from_uuid(
                    r.try_get("instance_id").map_err(map_sqlx_error)?,
                ),
                lock_ref: r.try_get("lock_ref").map_err(map_sqlx_error)?,
            });
        }

        // 6. Open trade item offers missing a matching trade lock on item_instances.
        for r in sqlx::query(&self.engine.sql(
            "SELECT t.trade_id, o.instance_id \
             FROM {{S}}.trade_sessions t \
             JOIN {{S}}.trade_item_offers o ON o.trade_id = t.trade_id \
             LEFT JOIN {{S}}.item_instances i ON i.instance_id = o.instance_id \
             WHERE t.status = 'open' \
               AND (i.instance_id IS NULL OR i.lock_kind IS DISTINCT FROM 'trade' OR i.lock_ref IS DISTINCT FROM t.trade_id::TEXT)",
        ))
        .fetch_all(&mut *tx)
        .await
        .map_err(map_sqlx_error)?
        {
            violations.push(InvariantViolation::UnlockedTradeOfferItem {
                trade_id: TradeId::from_uuid(r.try_get("trade_id").map_err(map_sqlx_error)?),
                instance_id: InstanceId::from_uuid(
                    r.try_get("instance_id").map_err(map_sqlx_error)?,
                ),
            });
        }

        // 7. Open trade currency offers vs escrow currency_accounts balances.
        for r in sqlx::query(&self.engine.sql(
            "WITH expected AS ( \
                SELECT t.trade_id, t.realm_id, o.currency_id, SUM(o.amount)::BIGINT AS expected_escrow \
                FROM {{S}}.trade_sessions t \
                JOIN {{S}}.trade_currency_offers o ON o.trade_id = t.trade_id \
                WHERE t.status = 'open' \
                GROUP BY t.trade_id, t.realm_id, o.currency_id \
             ) \
             SELECT e.trade_id, e.currency_id, e.expected_escrow, COALESCE(c.balance, 0)::BIGINT AS actual_escrow \
             FROM expected e \
             LEFT JOIN {{S}}.currency_accounts c \
               ON c.account_key = 'escrow:' || e.realm_id || ':trade:' || e.trade_id::TEXT || ':' || e.currency_id \
             WHERE COALESCE(c.balance, 0) <> e.expected_escrow",
        ))
        .fetch_all(&mut *tx)
        .await
        .map_err(map_sqlx_error)?
        {
            violations.push(InvariantViolation::EscrowBalanceMismatch {
                trade_id: TradeId::from_uuid(r.try_get("trade_id").map_err(map_sqlx_error)?),
                currency_id: CurrencyId::new(
                    r.try_get::<String, _>("currency_id")
                        .map_err(map_sqlx_error)?,
                )?,
                expected_escrow: r.try_get("expected_escrow").map_err(map_sqlx_error)?,
                actual_escrow: r.try_get("actual_escrow").map_err(map_sqlx_error)?,
            });
        }

        let has_auctions: bool = sqlx::query_scalar(
            &self
                .engine
                .sql("SELECT to_regclass('{{S}}.auction_listings') IS NOT NULL"),
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(map_sqlx_error)?;

        let auctions_checked: usize = if has_auctions {
            let cnt: i64 = sqlx::query_scalar(
                &self
                    .engine
                    .sql("SELECT COUNT(*)::BIGINT FROM {{S}}.auction_listings"),
            )
            .fetch_one(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;
            usize::try_from(cnt).unwrap_or(0)
        } else {
            0
        };

        // 7b. Auction item lock bijection & auction bid/deposit/payout escrow reconciliation.
        if has_auctions {
            for r in sqlx::query(&self.engine.sql(
                "SELECT i.instance_id, COALESCE(i.lock_ref, '') AS lock_ref \
                 FROM {{S}}.item_instances i \
                 LEFT JOIN {{S}}.auction_listings a \
                   ON a.listing_id::TEXT = i.lock_ref AND a.status = 'active' AND a.instance_id = i.instance_id \
                 WHERE i.lock_kind = 'auction' AND a.listing_id IS NULL",
            ))
            .fetch_all(&mut *tx)
            .await
            .map_err(map_sqlx_error)?
            {
                violations.push(InvariantViolation::OrphanedAuctionItemLock {
                    instance_id: InstanceId::from_uuid(
                        r.try_get("instance_id").map_err(map_sqlx_error)?,
                    ),
                    lock_ref: r.try_get("lock_ref").map_err(map_sqlx_error)?,
                });
            }

            for r in sqlx::query(&self.engine.sql(
                "SELECT a.listing_id, a.instance_id \
                 FROM {{S}}.auction_listings a \
                 LEFT JOIN {{S}}.item_instances i ON i.instance_id = a.instance_id \
                 WHERE a.status = 'active' \
                   AND (i.instance_id IS NULL OR i.lock_kind IS DISTINCT FROM 'auction' OR i.lock_ref IS DISTINCT FROM a.listing_id::TEXT)",
            ))
            .fetch_all(&mut *tx)
            .await
            .map_err(map_sqlx_error)?
            {
                violations.push(InvariantViolation::UnlockedAuctionItem {
                    listing_id: ListingId::from_uuid(
                        r.try_get("listing_id").map_err(map_sqlx_error)?,
                    ),
                    instance_id: InstanceId::from_uuid(
                        r.try_get("instance_id").map_err(map_sqlx_error)?,
                    ),
                });
            }

            // Active auction bid, deposit, and held payout escrow matching.
            for r in sqlx::query(&self.engine.sql(
                "WITH expected AS ( \
                    SELECT a.listing_id, 'auction_bid'::TEXT AS escrow_kind, a.currency_id, \
                           'escrow:' || a.realm_id || ':auction_bid:' || a.listing_id::TEXT || ':' || a.currency_id AS account_key, \
                           a.highest_bid AS expected_escrow \
                    FROM {{S}}.auction_listings a \
                    WHERE a.status = 'active' AND a.highest_bid IS NOT NULL AND a.highest_bid > 0 \
                    UNION ALL \
                    SELECT a.listing_id, 'auction_deposit'::TEXT AS escrow_kind, a.currency_id, \
                           'escrow:' || a.realm_id || ':auction_deposit:' || a.listing_id::TEXT || ':' || a.currency_id AS account_key, \
                           a.listing_deposit AS expected_escrow \
                    FROM {{S}}.auction_listings a \
                    WHERE a.status = 'active' AND a.listing_deposit > 0 \
                    UNION ALL \
                    SELECT a.listing_id, 'auction_payout'::TEXT AS escrow_kind, a.currency_id, \
                           'escrow:' || a.realm_id || ':auction_payout:' || a.listing_id::TEXT || ':' || a.currency_id AS account_key, \
                           a.payout_amount AS expected_escrow \
                    FROM {{S}}.auction_listings a \
                    WHERE a.status = 'sold' AND a.payout_status = 'held' AND a.payout_amount > 0 \
                 ) \
                 SELECT e.listing_id, e.escrow_kind, e.currency_id, e.expected_escrow, COALESCE(c.balance, 0)::BIGINT AS actual_escrow \
                 FROM expected e \
                 LEFT JOIN {{S}}.currency_accounts c ON c.account_key = e.account_key \
                 WHERE COALESCE(c.balance, 0) <> e.expected_escrow",
            ))
            .fetch_all(&mut *tx)
            .await
            .map_err(map_sqlx_error)?
            {
                violations.push(InvariantViolation::AuctionEscrowBalanceMismatch {
                    listing_id: ListingId::from_uuid(
                        r.try_get("listing_id").map_err(map_sqlx_error)?,
                    ),
                    escrow_kind: r.try_get("escrow_kind").map_err(map_sqlx_error)?,
                    currency_id: CurrencyId::new(
                        r.try_get::<String, _>("currency_id")
                            .map_err(map_sqlx_error)?,
                    )?,
                    expected_escrow: r.try_get("expected_escrow").map_err(map_sqlx_error)?,
                    actual_escrow: r.try_get("actual_escrow").map_err(map_sqlx_error)?,
                });
            }
        }

        // 8. Closed/cancelled/expired/unknown escrow accounts holding stranded non-zero funds.
        let orphan_escrow_sql = if has_auctions {
            self.engine.sql(
                "WITH active_escrow AS ( \
                    SELECT DISTINCT 'escrow:' || t.realm_id || ':trade:' || t.trade_id::TEXT || ':' || o.currency_id AS account_key \
                    FROM {{S}}.trade_sessions t \
                    JOIN {{S}}.trade_currency_offers o ON o.trade_id = t.trade_id \
                    WHERE t.status = 'open' \
                    UNION \
                    SELECT 'escrow:' || a.realm_id || ':auction_bid:' || a.listing_id::TEXT || ':' || a.currency_id \
                    FROM {{S}}.auction_listings a \
                    WHERE a.status = 'active' AND a.highest_bid IS NOT NULL AND a.highest_bid > 0 \
                    UNION \
                    SELECT 'escrow:' || a.realm_id || ':auction_deposit:' || a.listing_id::TEXT || ':' || a.currency_id \
                    FROM {{S}}.auction_listings a \
                    WHERE a.status = 'active' AND a.listing_deposit > 0 \
                    UNION \
                    SELECT 'escrow:' || a.realm_id || ':auction_payout:' || a.listing_id::TEXT || ':' || a.currency_id \
                    FROM {{S}}.auction_listings a \
                    WHERE a.status = 'sold' AND a.payout_status = 'held' AND a.payout_amount > 0 \
                 ) \
                 SELECT c.account_key, c.balance \
                 FROM {{S}}.currency_accounts c \
                 LEFT JOIN active_escrow a ON a.account_key = c.account_key \
                 WHERE c.account_key LIKE 'escrow:%' \
                   AND c.balance <> 0 \
                   AND a.account_key IS NULL",
            )
        } else {
            self.engine.sql(
                "WITH active_escrow AS ( \
                    SELECT DISTINCT 'escrow:' || t.realm_id || ':trade:' || t.trade_id::TEXT || ':' || o.currency_id AS account_key \
                    FROM {{S}}.trade_sessions t \
                    JOIN {{S}}.trade_currency_offers o ON o.trade_id = t.trade_id \
                    WHERE t.status = 'open' \
                 ) \
                 SELECT c.account_key, c.balance \
                 FROM {{S}}.currency_accounts c \
                 LEFT JOIN active_escrow a ON a.account_key = c.account_key \
                 WHERE c.account_key LIKE 'escrow:%' \
                   AND c.balance <> 0 \
                   AND a.account_key IS NULL",
            )
        };
        for r in sqlx::query(&orphan_escrow_sql)
            .fetch_all(&mut *tx)
            .await
            .map_err(map_sqlx_error)?
        {
            violations.push(InvariantViolation::OrphanedEscrowFunds {
                account_key: r.try_get("account_key").map_err(map_sqlx_error)?,
                balance: r.try_get("balance").map_err(map_sqlx_error)?,
            });
        }

        tx.commit().await.map_err(map_sqlx_error)?;

        Ok(InvariantReport {
            items_checked,
            accounts_checked,
            ledger_entries_checked,
            trades_checked,
            auctions_checked,
            violations,
        })
    }

    /// Writes snapshot-consistent `REPEATABLE READ` balance checkpoints per `(realm_id, currency_id)`
    /// coordinated by `pg_try_advisory_xact_lock` so concurrent workers never race or skew cutoffs.
    pub async fn write_balance_checkpoints(&self) -> Result<Vec<BalanceCheckpoint>> {
        self.engine
            .execute_with_retries(|_| async move {
                let mut tx = self.engine.pool.begin().await?;
                sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                    .execute(&mut *tx)
                    .await?;

                let lock_key =
                    advisory_lock_key(&self.engine.config.schema, "balance_checkpoints");
                let lock_row =
                    sqlx::query("SELECT pg_try_advisory_xact_lock($1) AS ok, NOW() AS ts")
                        .bind(lock_key)
                        .fetch_one(&mut *tx)
                        .await?;
                let acquired: bool = lock_row.try_get("ok")?;
                if !acquired {
                    tx.commit().await?;
                    return Ok(Vec::new());
                }
                let snap_now = match &self.engine.config.clock {
                    ClockSource::PostgresServerTime => lock_row.try_get::<DateTime<Utc>, _>("ts")?,
                    ClockSource::Injected(c) => c.now(),
                };

                // Both aggregates read the EXACT same REPEATABLE READ MVCC snapshot (no pre-tx cutoff skew).
                let acct_rows = sqlx::query(&self.engine.sql(
                    "SELECT realm_id, currency_id, COALESCE(SUM(balance), 0)::BIGINT AS net_sum, COUNT(*)::INT AS cnt \
                     FROM {{S}}.currency_accounts GROUP BY realm_id, currency_id",
                ))
                .fetch_all(&mut *tx)
                .await?;

                let ledger_rows = sqlx::query(&self.engine.sql(
                    "SELECT realm_id, currency_id, COALESCE(SUM(delta), 0)::BIGINT AS net_sum, MAX(occurred_at) AS max_ts \
                     FROM {{S}}.ledger_entries GROUP BY realm_id, currency_id",
                ))
                .fetch_all(&mut *tx)
                .await?;

                let mut ledger_map: BTreeMap<(String, String), LedgerAggregate> = BTreeMap::new();
                for r in ledger_rows {
                    let realm: String = r.try_get("realm_id")?;
                    let cur: String = r.try_get("currency_id")?;
                    let sum: i64 = r.try_get("net_sum")?;
                    let max_ts: Option<DateTime<Utc>> = r.try_get("max_ts")?;
                    ledger_map.insert((realm, cur), LedgerAggregate { sum, max_ts });
                }

                let mut checkpoints = Vec::with_capacity(acct_rows.len());
                let insert_sql = self.engine.sql(
                    "INSERT INTO {{S}}.balance_checkpoints \
                     (checkpoint_id, realm_id, currency_id, cutoff_at, net_account_sum, net_ledger_sum, accounts_checked, created_at) \
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
                );
                for r in acct_rows {
                    let realm_str: String = r.try_get("realm_id")?;
                    let cur_str: String = r.try_get("currency_id")?;
                    let net_acct: i64 = r.try_get("net_sum")?;
                    let cnt: i32 = r.try_get("cnt")?;
                    let agg = ledger_map
                        .get(&(realm_str.clone(), cur_str.clone()))
                        .copied()
                        .unwrap_or_default();
                    let net_ledger = agg.sum;
                    let cutoff_at = agg.max_ts.unwrap_or(snap_now);
                    let cp_id = trademaster_domain::EventId::new_v7(snap_now).as_uuid();
                    sqlx::query(&insert_sql)
                        .bind(cp_id)
                        .bind(&realm_str)
                        .bind(&cur_str)
                        .bind(cutoff_at)
                        .bind(net_acct)
                        .bind(net_ledger)
                        .bind(cnt)
                        .bind(snap_now)
                        .execute(&mut *tx)
                        .await?;
                    checkpoints.push(BalanceCheckpoint {
                        checkpoint_id: cp_id,
                        realm_id: RealmId::new(realm_str)?,
                        currency_id: CurrencyId::new(cur_str)?,
                        cutoff_at,
                        net_account_sum: net_acct,
                        net_ledger_sum: net_ledger,
                        accounts_checked: cnt,
                    });
                }

                tx.commit().await?;
                Ok(checkpoints)
            })
            .await
    }
}
