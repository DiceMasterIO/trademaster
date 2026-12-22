//! Audited privileged admin API (`AdminOps`) requiring mandatory `operator_id` and `reason`.
//!
//! All player references written to immutable ledger/event tables are pseudonymized to opaque
//! GDPR `SubjectId`s. Erasure, invariant audits, and ledger re-basing are implemented in the
//! `erasure` and `invariants` modules.

use crate::PgEconomy;
use crate::internal::{IdempotencyClaim, MarketGate, TxFailure, TxResult};
use crate::player::PgCurrencyTransferResult;
use crate::stmt;
use chrono::{DateTime, Utc};
use rand::Rng;
use serde_json::{Value, json};
use sqlx::{Postgres, Transaction};
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, CharacterId, ContainerId, CorrelationId,
    CurrencyBucket, CurrencyId, CurrencyPosting, EconomyError, EntityRef, EntityType, EventSource,
    EventType, IdempotencyKey, InstanceId, ItemInstance, LockKind, RealmId, Result, TemplateId,
    TemplateRule, TxId, canonical_request_hash, item_event_snapshot, player_currency_account_key,
    system_sink_stripe, validate_metadata, validate_new_or_growing_stack,
    validate_split_or_consume,
};

pub use crate::invariants::BalanceCheckpoint;

pub use trademaster_domain::TemplateRulePatch;

/// Privileged admin operations handle (`economy.admin()`).
///
/// Methods taking an [`IdempotencyKey`] replay their first result when repeated. The others set
/// a state (`set_*`, `force_unlock_item`, `anonymize_subject`, `rebase_ledger_totals`), so
/// repeating one after a lost reply leaves the same state and only adds another audit event.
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
        validate_metadata("metadata", &metadata)?;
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
                    stmt::query(&insert_sql)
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
                        stmt::query(&del)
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
                        stmt::query(&upd)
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
                                "amount": amount,
                                "postings": &postings,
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
    ///
    /// Sets a state: repeating the call is harmless, but it does release a lock taken since.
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
                stmt::query(&upd)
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
    ///
    /// Replaces the whole rule, so it is naturally idempotent; the last of two concurrent calls
    /// wins.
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
                self.write_template_rule_in_tx(&mut tx, ctx, rule, None, corr, now)
                    .await?;
                tx.commit().await?;
                Ok(())
            })
            .await
    }

    /// Changes only the fields `patch` carries, returning the stored rule.
    ///
    /// The rule is read and written under a row lock, so changes to different fields made at
    /// the same time are all kept. A template without a rule gets one only when `patch` carries
    /// every field.
    ///
    /// # Errors
    /// `InvalidInput` when `patch` is empty, sets a stack size below 1, or omits fields of a
    /// template that has no rule yet.
    pub async fn patch_template_rule(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        template_id: &TemplateId,
        patch: TemplateRulePatch,
    ) -> Result<TemplateRule> {
        patch.validate()?;
        let corr = self.engine.new_correlation_id();
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_tx().await?;
                // A row lock cannot cover a row that does not exist yet; creating needs every
                // field, so two creations cannot mix.
                stmt::query(&self.engine.sql(
                    "SELECT 1 FROM {{S}}.template_rules \
                     WHERE realm_id = $1 AND template_id = $2 FOR UPDATE",
                ))
                .bind(realm_id.as_str())
                .bind(template_id.as_str())
                .execute(&mut *tx)
                .await?;
                let previous = self
                    .engine
                    .load_template_rule_in_tx(&mut tx, realm_id, template_id)
                    .await?;
                let rule = patch
                    .apply(previous.as_ref(), realm_id, template_id)
                    .map_err(TxFailure::Domain)?;
                self.write_template_rule_in_tx(&mut tx, ctx, &rule, previous.as_ref(), corr, now)
                    .await?;
                tx.commit().await?;
                Ok(rule)
            })
            .await
    }

    async fn write_template_rule_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: &AdminContext,
        rule: &TemplateRule,
        previous: Option<&TemplateRule>,
        corr: CorrelationId,
        now: DateTime<Utc>,
    ) -> TxResult<()> {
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
        stmt::query(&sql)
            .bind(rule.realm_id.as_str())
            .bind(rule.template_id.as_str())
            .bind(rule.max_stack_size)
            .bind(rule.binding_policy.as_str())
            .bind(rule.retired)
            .bind(rule.frozen)
            .bind(now)
            .execute(&mut **tx)
            .await?;

        self.engine
            .append_event_in_tx(
                tx,
                &rule.realm_id,
                TxId::new_v7(now),
                corr,
                None,
                None,
                Some(ctx.operator_id.as_str()),
                None,
                EventSource::GmCli,
                EventType::TemplateRuleUpdated,
                Some(&ctx.reason),
                previous.and_then(|r| serde_json::to_value(r).ok()),
                serde_json::to_value(rule).ok(),
                &[EntityRef::new(
                    EntityType::Template,
                    rule.template_id.to_string(),
                )],
                now,
            )
            .await?;
        Ok(())
    }

    /// Pauses or unpauses P2P trading and transfers between accounts for `realm_id`.
    ///
    /// Waits for operations already in progress; once this returns, none can commit any more.
    ///
    /// Sets a state, so repeating it is harmless and only adds another audit event.
    pub async fn set_trading_paused(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        paused: bool,
    ) -> Result<()> {
        let corr = self.engine.new_correlation_id();
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, _) = self.engine.begin_maintenance_tx().await?;
                self.engine
                    .hold_gate_in_tx(&mut tx, realm_id, MarketGate::Trading)
                    .await?;
                let now = self.engine.refresh_now(&mut tx).await?;
                let reason = paused.then_some(ctx.reason.as_str());
                let sql = self.engine.sql(
                    "INSERT INTO {{S}}.circuit_breakers (realm_id, trading_paused_reason, auctions_paused_reason, updated_at) \
                     VALUES ($1, $2, NULL, $3) \
                     ON CONFLICT (realm_id) DO UPDATE \
                     SET trading_paused_reason = EXCLUDED.trading_paused_reason, updated_at = EXCLUDED.updated_at",
                );
                stmt::query(&sql)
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
    ///
    /// Waits for operations already in progress; once this returns, none can commit any more.
    /// While paused, expired listings are not settled and held payouts are not released. Resuming
    /// moves the deadline of every listing that was live when the pause began by the length of
    /// the pause.
    ///
    /// Sets a state, so repeating it is harmless: a second pause keeps the start of the first and
    /// a second resume extends nothing. Either only adds another audit event.
    pub async fn set_auctions_paused(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        paused: bool,
    ) -> Result<()> {
        let corr = self.engine.new_correlation_id();
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, _) = self.engine.begin_maintenance_tx().await?;
                self.engine
                    .hold_gate_in_tx(&mut tx, realm_id, MarketGate::Auctions)
                    .await?;
                let now = self.engine.refresh_now(&mut tx).await?;
                let paused_at: Option<DateTime<Utc>> = stmt::query_scalar(&self.engine.sql(
                    "SELECT auctions_paused_at FROM {{S}}.circuit_breakers WHERE realm_id = $1 FOR UPDATE",
                ))
                .bind(realm_id.as_str())
                .fetch_optional(&mut *tx)
                .await?
                .flatten();
                stmt::query(&self.engine.sql(
                    "INSERT INTO {{S}}.circuit_breakers \
                         (realm_id, auctions_paused_reason, auctions_paused_at, updated_at) \
                     VALUES ($1, $2, $3, $4) \
                     ON CONFLICT (realm_id) DO UPDATE \
                     SET auctions_paused_reason = EXCLUDED.auctions_paused_reason, \
                         auctions_paused_at = EXCLUDED.auctions_paused_at, \
                         updated_at = EXCLUDED.updated_at",
                ))
                .bind(realm_id.as_str())
                .bind(paused.then_some(ctx.reason.as_str()))
                .bind(paused.then(|| paused_at.unwrap_or(now)))
                .bind(now)
                .execute(&mut *tx)
                .await?;

                let tx_id = TxId::new_v7(now);
                if let Some(paused_at) = paused_at
                    && !paused
                {
                    self.engine
                        .extend_auctions_after_pause_in_tx(
                            &mut tx, ctx, realm_id, paused_at, tx_id, corr, now,
                        )
                        .await?;
                }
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
    ///
    /// Sets a state, so it is naturally idempotent; quarantining again replaces the reason.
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
                    stmt::query(&sql)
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
                    stmt::query(&sql)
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
}
