//! Player-facing economy operations (`PlayerOps`) enforcing ownership, active locks,
//! binding policies, caps, point-lookup circuit breakers, strict global lock ordering,
//! anti-laundering bucket provenance, GDPR pseudonymization, and out-of-tx rejection logging.

use crate::PgEconomy;
use crate::error::map_sqlx_error;
use crate::internal::{
    MarketGate, TRADE_COLUMNS, TxFailure, TxResult, decode_currency_row, decode_item_row,
    redirect_refunds,
};
use crate::migrate::advisory_lock_key;
use crate::stmt;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{PgConnection, Postgres, Row, Transaction};
use std::collections::BTreeMap;
use std::ops::AsyncFn;
use trademaster_domain::prepare::canonicalize_json;
use trademaster_domain::types::apply_metadata_patch;
use trademaster_domain::{
    AccountId, BindingPolicy, CharacterId, ContainerId, CurrencyAccount, CurrencyBucket,
    CurrencyId, CurrencyPosting, EconomyError, EntityRef, EntityType, EventSource, EventType,
    IdempotencyKey, InstanceId, ItemInstance, ItemLock, LockKind, LockRef, MetadataPatch,
    PreparedTokenId, PreparedTradeCommitToken, PreparedTransferToken, RealmId, Result,
    SpendPriority, TradeId, TradeSession, TradeStatus, TxId, add_escrow_legs, checked_add_i64,
    escrow_trade_account_key, item_event_snapshot, plan_spend_split, plan_spend_split_outliving,
    player_currency_account_key, saturating_deadline, take_refund_legs_by_priority, trade_deadline,
    trade_event_snapshot, validate_bind_on_equip, validate_metadata, validate_new_or_growing_stack,
    validate_split_or_consume, validate_transfer_binding, wallet_spendable,
};

/// Result of splitting a stack in PostgreSQL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgSplitResult {
    /// Updated parent stack with reduced quantity.
    pub parent: ItemInstance,
    /// Newly created child stack carrying the split quantity.
    pub child: ItemInstance,
    /// Explicit parent ID for studio sidecar-table handlers.
    pub parent_instance_id: InstanceId,
}

/// Result of a balanced double-entry currency transfer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgCurrencyTransferResult {
    /// Atomic transaction ID.
    pub tx_id: TxId,
    /// Balanced double-entry legs committed to `ledger_entries`.
    pub postings: Vec<CurrencyPosting>,
}

/// Player-facing API surface (`economy.player()`).
pub struct PlayerOps<'a> {
    pub(crate) engine: &'a PgEconomy,
}

impl PlayerOps<'_> {
    /// Returns what one wallet can spend now, net of any debt. Negative while it owes more than it
    /// holds.
    pub async fn spendable_balance(
        &self,
        realm_id: &RealmId,
        account_id: &AccountId,
        character_id: Option<&CharacterId>,
        currency_id: &CurrencyId,
    ) -> Result<i64> {
        self.engine
            .within_operation_timeout(self.read_spendable_balance(
                realm_id,
                account_id,
                character_id,
                currency_id,
            ))
            .await
    }

    async fn read_spendable_balance(
        &self,
        realm_id: &RealmId,
        account_id: &AccountId,
        character_id: Option<&CharacterId>,
        currency_id: &CurrencyId,
    ) -> Result<i64> {
        let (mut tx, now) = self.engine.begin_read_tx().await?;
        let Some(subject_id) = self
            .engine
            .lookup_subject_in_tx(&mut tx, realm_id, account_id)
            .await?
        else {
            tx.commit().await.map_err(map_sqlx_error)?;
            return Ok(0);
        };
        let owner_str = subject_id.to_string();
        let sql = self.engine.sql(
            "SELECT account_key, realm_id, account_id, character_id, currency_id, bucket, \
                    expires_at, balance, allow_negative, version \
             FROM {{S}}.currency_accounts \
             WHERE realm_id = $1 AND account_id = $2 \
               AND character_id IS NOT DISTINCT FROM $3 AND currency_id = $4 AND balance <> 0",
        );
        let rows = stmt::query(&sql)
            .bind(realm_id.as_str())
            .bind(&owner_str)
            .bind(character_id.map(CharacterId::as_str))
            .bind(currency_id.as_str())
            .fetch_all(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;
        tx.commit().await.map_err(map_sqlx_error)?;
        let wallet = rows
            .iter()
            .map(decode_currency_row)
            .collect::<TxResult<Vec<_>>>()?;
        Ok(wallet_spendable(&wallet, now))
    }

    /// Reads an item instance by ID within `realm_id`.
    pub async fn get_item(
        &self,
        realm_id: &RealmId,
        instance_id: InstanceId,
    ) -> Result<Option<ItemInstance>> {
        self.engine
            .within_operation_timeout(self.read_item(realm_id, instance_id))
            .await
    }

    async fn read_item(
        &self,
        realm_id: &RealmId,
        instance_id: InstanceId,
    ) -> Result<Option<ItemInstance>> {
        let sql = self.engine.sql(
            "SELECT instance_id, realm_id, template_id, account_id, character_id, container_id, \
                    quantity, binding_policy, lock_kind, lock_ref, lock_expires_at, version, metadata \
             FROM {{S}}.item_instances WHERE realm_id = $1 AND instance_id = $2",
        );
        let (mut tx, _) = self.engine.begin_read_tx().await?;
        let row = stmt::query(&sql)
            .bind(realm_id.as_str())
            .bind(instance_id.as_uuid())
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;
        tx.commit().await.map_err(map_sqlx_error)?;
        Ok(row.as_ref().map(decode_item_row).transpose()?)
    }

    /// Transfers an unlocked, non-bound item instance to a destination account/character/container.
    #[allow(clippy::too_many_arguments)]
    pub async fn transfer_item(
        &self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        instance_id: InstanceId,
        to_account: &AccountId,
        to_character: Option<&CharacterId>,
        to_container: &ContainerId,
        expected_version: Option<i64>,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ItemInstance> {
        self.transfer_item_inner(
            realm_id,
            actor_account,
            instance_id,
            to_account,
            to_character,
            to_container,
            expected_version,
            None,
            idempotency_key,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn transfer_item_inner(
        &self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        instance_id: InstanceId,
        to_account: &AccountId,
        to_character: Option<&CharacterId>,
        to_container: &ContainerId,
        expected_version: Option<i64>,
        prepared_token: Option<&PreparedTransferToken>,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ItemInstance> {
        let payload = json!({
            "realm_id": realm_id, "actor": actor_account, "instance_id": instance_id,
            "to_account": to_account, "to_character": to_character, "to_container": to_container,
            "expected_version": expected_version
        });
        self.engine
            .run_idempotent_player_op(
                "transfer_item",
                realm_id,
                idempotency_key,
                &payload,
                actor_account,
                Some(EntityType::Item),
                Some(instance_id.to_string()),
                |mut tx, now, tx_id, corr| async move {
                    if let Some(tok) = prepared_token {
                        tok.ensure_valid_at(now)?;
                        self.engine
                            .spend_token_in_tx(&mut tx, tok.token_id, tok.expires_at)
                            .await?;
                    }
                    self.engine
                        .check_breakers_in_tx(
                            &mut tx,
                            realm_id,
                            actor_account != to_account,
                            &[actor_account],
                            &[],
                        )
                        .await?;

                    let mut locked = self
                        .engine
                        .lock_items_ordered_in_tx(&mut tx, realm_id, &[instance_id])
                        .await?;
                    let item = locked
                        .remove(&instance_id)
                        .ok_or_else(|| EconomyError::NotFound {
                            entity_type: "item".to_string(),
                            entity_id: instance_id.to_string(),
                        })?;
                    if &item.account_id != actor_account {
                        return Err(TxFailure::Domain(EconomyError::UnauthorizedOwner {
                            entity_id: instance_id.to_string(),
                            expected_account: item.account_id.to_string(),
                            actual_account: actor_account.to_string(),
                        }));
                    }
                    if let Some(exp) = expected_version
                        && item.version != exp
                    {
                        return Err(TxFailure::Domain(EconomyError::StaleVersion {
                            entity_id: instance_id.to_string(),
                            expected: exp,
                            actual: item.version,
                        }));
                    }
                    item.ensure_unlocked(now)?;
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, false, &[], &[&item.template_id])
                        .await?;
                    let rule = self
                        .engine
                        .load_template_rule_in_tx(&mut tx, realm_id, &item.template_id)
                        .await?;
                    validate_transfer_binding(&item, to_account, to_character, rule.as_ref())?;

                    let from_subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, actor_account, now)
                        .await?;
                    let to_subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, to_account, now)
                        .await?;
                    self.engine
                        .emit_lazy_unlock_if_expired_in_tx(&mut tx, &item, from_subj, tx_id, corr, now)
                        .await?;

                    let before = Some(item_event_snapshot(&item, from_subj));
                    let upd = self.engine.sql(
                        "UPDATE {{S}}.item_instances \
                         SET account_id = $2, character_id = $3, container_id = $4, \
                             lock_kind = NULL, lock_ref = NULL, lock_expires_at = NULL, version = version + 1 \
                         WHERE instance_id = $1",
                    );
                    stmt::query(&upd)
                        .bind(instance_id.as_uuid())
                        .bind(to_account.as_str())
                        .bind(to_character.map(CharacterId::as_str))
                        .bind(to_container.as_str())
                        .execute(&mut *tx)
                        .await?;

                    let mut updated = item;
                    updated.account_id = to_account.clone();
                    updated.character_id = to_character.cloned();
                    updated.container_id = to_container.clone();
                    updated.lock = None;
                    updated.version += 1;

                    let from_str = from_subj.to_string();
                    let to_str = to_subj.to_string();
                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(&from_str),
                            None,
                            EventSource::PlayerRpc,
                            EventType::ItemMovedContainer,
                            None,
                            before,
                            Some(item_event_snapshot(&updated, to_subj)),
                            &[
                                EntityRef::new(EntityType::Item, instance_id.to_string()),
                                EntityRef::new(EntityType::Account, from_str.clone()),
                                EntityRef::new(EntityType::Account, to_str),
                            ],
                            now,
                        )
                        .await?;
                    Ok((tx, updated))
                },
            )
            .await
    }

    /// Prepares an optimistic transfer token without holding DB locks across FFI boundaries.
    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_transfer_item(
        &self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        instance_id: InstanceId,
        to_account: &AccountId,
        to_character: Option<&CharacterId>,
        to_container: &ContainerId,
    ) -> Result<PreparedTransferToken> {
        self.engine
            .within_operation_timeout(self.assess_transfer_item(
                realm_id,
                actor_account,
                instance_id,
                to_account,
                to_character,
                to_container,
            ))
            .await
    }

    async fn assess_transfer_item(
        &self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        instance_id: InstanceId,
        to_account: &AccountId,
        to_character: Option<&CharacterId>,
        to_container: &ContainerId,
    ) -> Result<PreparedTransferToken> {
        let (mut tx, now) = self.engine.begin_read_tx().await?;
        if actor_account != to_account {
            self.engine
                .check_gate_in_tx(&mut tx, realm_id, MarketGate::Trading)
                .await?;
        }
        self.engine
            .check_breakers_in_tx(&mut tx, realm_id, false, &[actor_account], &[])
            .await?;

        let sql = self.engine.sql(
            "SELECT instance_id, realm_id, template_id, account_id, character_id, container_id, \
                    quantity, binding_policy, lock_kind, lock_ref, lock_expires_at, version, metadata \
             FROM {{S}}.item_instances WHERE realm_id = $1 AND instance_id = $2",
        );
        let row = stmt::query(&sql)
            .bind(realm_id.as_str())
            .bind(instance_id.as_uuid())
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_sqlx_error)?
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "item".to_string(),
                entity_id: instance_id.to_string(),
            })?;
        let item = decode_item_row(&row)?;
        if &item.account_id != actor_account {
            return Err(EconomyError::UnauthorizedOwner {
                entity_id: instance_id.to_string(),
                expected_account: item.account_id.to_string(),
                actual_account: actor_account.to_string(),
            });
        }
        item.ensure_unlocked(now)?;
        self.engine
            .check_breakers_in_tx(&mut tx, realm_id, false, &[], &[&item.template_id])
            .await?;
        let rule = self
            .engine
            .load_template_rule_in_tx(&mut tx, realm_id, &item.template_id)
            .await?;
        validate_transfer_binding(&item, to_account, to_character, rule.as_ref())?;
        tx.commit().await.map_err(map_sqlx_error)?;

        self.engine
            .sign_token(PreparedTransferToken {
                token_id: PreparedTokenId::new_v7(now),
                realm_id: realm_id.clone(),
                instance_id,
                expected_version: item.version,
                expected_from_account: actor_account.clone(),
                to_account: to_account.clone(),
                to_character: to_character.cloned(),
                to_container: to_container.clone(),
                issued_at: now,
                expires_at: saturating_deadline(now, self.engine.config.prepared_token_ttl),
                signature: String::new(),
            })
            .await
    }

    /// Commits a prepared optimistic transfer token, re-checking token TTL and item version in-tx.
    pub async fn commit_prepared_transfer(
        &self,
        token: &PreparedTransferToken,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ItemInstance> {
        self.engine.verify_token(token).await?;
        self.transfer_item_inner(
            &token.realm_id,
            &token.expected_from_account,
            token.instance_id,
            &token.to_account,
            token.to_character.as_ref(),
            &token.to_container,
            Some(token.expected_version),
            Some(token),
            idempotency_key,
        )
        .await
    }

    /// Splits a quantity off an unlocked stack (grandfathered oversized/retired stacks remain splittable).
    pub async fn split_item(
        &self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        instance_id: InstanceId,
        split_qty: i64,
        idempotency_key: &IdempotencyKey,
    ) -> Result<PgSplitResult> {
        let payload = json!({
            "realm_id": realm_id, "actor": actor_account, "instance_id": instance_id, "split_qty": split_qty
        });
        self.engine
            .run_idempotent_player_op(
                "split_item",
                realm_id,
                idempotency_key,
                &payload,
                actor_account,
                Some(EntityType::Item),
                Some(instance_id.to_string()),
                |mut tx, now, tx_id, corr| async move {
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, false, &[actor_account], &[])
                        .await?;

                    let mut locked = self
                        .engine
                        .lock_items_ordered_in_tx(&mut tx, realm_id, &[instance_id])
                        .await?;
                    let item = locked
                        .remove(&instance_id)
                        .ok_or_else(|| EconomyError::NotFound {
                            entity_type: "item".to_string(),
                            entity_id: instance_id.to_string(),
                        })?;
                    if &item.account_id != actor_account {
                        return Err(TxFailure::Domain(EconomyError::UnauthorizedOwner {
                            entity_id: instance_id.to_string(),
                            expected_account: item.account_id.to_string(),
                            actual_account: actor_account.to_string(),
                        }));
                    }
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, false, &[], &[&item.template_id])
                        .await?;
                    item.ensure_unlocked(now)?;
                    let remaining =
                        validate_split_or_consume(instance_id, item.quantity, split_qty, false)?;

                    let subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, actor_account, now)
                        .await?;
                    self.engine
                        .emit_lazy_unlock_if_expired_in_tx(&mut tx, &item, subj, tx_id, corr, now)
                        .await?;

                    let before = Some(item_event_snapshot(&item, subj));
                    let child_id = InstanceId::new_v7(now);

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

                    let ins = self.engine.sql(
                        "INSERT INTO {{S}}.item_instances \
                         (instance_id, realm_id, template_id, account_id, character_id, container_id, \
                          quantity, binding_policy, lock_kind, lock_ref, lock_expires_at, version, metadata) \
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULL, NULL, NULL, 1, $9)",
                    );
                    stmt::query(&ins)
                        .bind(child_id.as_uuid())
                        .bind(item.realm_id.as_str())
                        .bind(item.template_id.as_str())
                        .bind(item.account_id.as_str())
                        .bind(item.character_id.as_ref().map(CharacterId::as_str))
                        .bind(item.container_id.as_str())
                        .bind(split_qty)
                        .bind(item.binding_policy.as_str())
                        .bind(&item.metadata)
                        .execute(&mut *tx)
                        .await?;

                    let mut parent = item.clone();
                    parent.quantity = remaining;
                    parent.lock = None;
                    parent.version += 1;

                    let child = ItemInstance {
                        instance_id: child_id,
                        realm_id: item.realm_id,
                        template_id: item.template_id,
                        account_id: item.account_id,
                        character_id: item.character_id,
                        container_id: item.container_id,
                        quantity: split_qty,
                        binding_policy: item.binding_policy,
                        lock: None,
                        version: 1,
                        metadata: item.metadata,
                    };

                    let subj_str = subj.to_string();
                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(&subj_str),
                            None,
                            EventSource::PlayerRpc,
                            EventType::ItemSplit,
                            None,
                            before,
                            Some(json!({
                                "parent": item_event_snapshot(&parent, subj),
                                "child": item_event_snapshot(&child, subj),
                                "parent_instance_id": instance_id
                            })),
                            &[
                                EntityRef::new(EntityType::Item, instance_id.to_string()),
                                EntityRef::new(EntityType::Item, child_id.to_string()),
                                EntityRef::new(EntityType::Account, subj_str.clone()),
                            ],
                            now,
                        )
                        .await?;

                    Ok((
                        tx,
                        PgSplitResult {
                            parent,
                            child,
                            parent_instance_id: instance_id,
                        },
                    ))
                },
            )
            .await
    }

    /// Merges `source_id` completely into `target_id` using canonical `instance_id ASC` locking.
    pub async fn merge_items(
        &self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        source_id: InstanceId,
        target_id: InstanceId,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ItemInstance> {
        let payload = json!({
            "realm_id": realm_id, "actor": actor_account, "source_id": source_id, "target_id": target_id
        });
        self.engine
            .run_idempotent_player_op(
                "merge_items",
                realm_id,
                idempotency_key,
                &payload,
                actor_account,
                Some(EntityType::Item),
                Some(target_id.to_string()),
                |mut tx, now, tx_id, corr| async move {
                    if source_id == target_id {
                        return Err(TxFailure::Domain(EconomyError::InvalidInput {
                            field: "target_id".to_string(),
                            reason: "cannot merge a stack into itself".to_string(),
                        }));
                    }
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, false, &[actor_account], &[])
                        .await?;

                    let mut locked = self
                        .engine
                        .lock_items_ordered_in_tx(&mut tx, realm_id, &[source_id, target_id])
                        .await?;
                    let src = locked
                        .remove(&source_id)
                        .ok_or_else(|| EconomyError::NotFound {
                            entity_type: "item".to_string(),
                            entity_id: source_id.to_string(),
                        })?;
                    let dst = locked
                        .remove(&target_id)
                        .ok_or_else(|| EconomyError::NotFound {
                            entity_type: "item".to_string(),
                            entity_id: target_id.to_string(),
                        })?;
                    if &src.account_id != actor_account || &dst.account_id != actor_account {
                        return Err(TxFailure::Domain(EconomyError::UnauthorizedOwner {
                            entity_id: source_id.to_string(),
                            expected_account: src.account_id.to_string(),
                            actual_account: actor_account.to_string(),
                        }));
                    }
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, false, &[], &[&src.template_id])
                        .await?;
                    src.ensure_unlocked(now)?;
                    dst.ensure_unlocked(now)?;
                    if src.template_id != dst.template_id
                        || src.character_id != dst.character_id
                        || src.container_id != dst.container_id
                        || src.binding_policy != dst.binding_policy
                        || canonicalize_json(&src.metadata) != canonicalize_json(&dst.metadata)
                    {
                        return Err(TxFailure::Domain(EconomyError::StackMergeMismatch {
                            reason:
                                "template, character, container, binding, and metadata must match"
                                    .to_string(),
                        }));
                    }

                    let combined = checked_add_i64(dst.quantity, src.quantity, "merge_items")?;
                    let rule = self
                        .engine
                        .load_template_rule_in_tx(&mut tx, realm_id, &dst.template_id)
                        .await?;
                    validate_new_or_growing_stack(rule.as_ref(), combined, false)?;

                    let subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, actor_account, now)
                        .await?;
                    self.engine
                        .emit_lazy_unlock_if_expired_in_tx(&mut tx, &src, subj, tx_id, corr, now)
                        .await?;
                    self.engine
                        .emit_lazy_unlock_if_expired_in_tx(&mut tx, &dst, subj, tx_id, corr, now)
                        .await?;

                    let before = json!({
                        "source": item_event_snapshot(&src, subj),
                        "target": item_event_snapshot(&dst, subj)
                    });
                    let del = self
                        .engine
                        .sql("DELETE FROM {{S}}.item_instances WHERE instance_id = $1");
                    stmt::query(&del)
                        .bind(source_id.as_uuid())
                        .execute(&mut *tx)
                        .await?;

                    let upd = self.engine.sql(
                        "UPDATE {{S}}.item_instances \
                         SET quantity = $2, lock_kind = NULL, lock_ref = NULL, lock_expires_at = NULL, version = version + 1 \
                         WHERE instance_id = $1",
                    );
                    stmt::query(&upd)
                        .bind(target_id.as_uuid())
                        .bind(combined)
                        .execute(&mut *tx)
                        .await?;

                    let mut merged = dst;
                    merged.quantity = combined;
                    merged.lock = None;
                    merged.version += 1;

                    let subj_str = subj.to_string();
                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(&subj_str),
                            None,
                            EventSource::PlayerRpc,
                            EventType::ItemMerged,
                            None,
                            Some(before),
                            Some(item_event_snapshot(&merged, subj)),
                            &[
                                EntityRef::new(EntityType::Item, source_id.to_string()),
                                EntityRef::new(EntityType::Item, target_id.to_string()),
                                EntityRef::new(EntityType::Account, subj_str.clone()),
                            ],
                            now,
                        )
                        .await?;
                    Ok((tx, merged))
                },
            )
            .await
    }

    /// Updates JSONB metadata with optimistic version checking and automatic stack splitting.
    #[allow(clippy::too_many_arguments)]
    pub async fn update_metadata(
        &self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        instance_id: InstanceId,
        expected_version: i64,
        affect_quantity: Option<i64>,
        patch: MetadataPatch,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ItemInstance> {
        let (MetadataPatch::Replace(value) | MetadataPatch::MergePatch(value)) = &patch;
        validate_metadata("metadata", value)?;
        let payload = json!({
            "realm_id": realm_id, "actor": actor_account, "instance_id": instance_id,
            "expected_version": expected_version, "affect_quantity": affect_quantity, "patch": &patch
        });
        let patch_ref = &patch;
        self.engine
            .run_idempotent_player_op(
                "update_metadata",
                realm_id,
                idempotency_key,
                &payload,
                actor_account,
                Some(EntityType::Item),
                Some(instance_id.to_string()),
                |mut tx, now, tx_id, corr| async move {
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, false, &[actor_account], &[])
                        .await?;

                    let mut locked = self
                        .engine
                        .lock_items_ordered_in_tx(&mut tx, realm_id, &[instance_id])
                        .await?;
                    let item = locked
                        .remove(&instance_id)
                        .ok_or_else(|| EconomyError::NotFound {
                            entity_type: "item".to_string(),
                            entity_id: instance_id.to_string(),
                        })?;
                    if &item.account_id != actor_account {
                        return Err(TxFailure::Domain(EconomyError::UnauthorizedOwner {
                            entity_id: instance_id.to_string(),
                            expected_account: item.account_id.to_string(),
                            actual_account: actor_account.to_string(),
                        }));
                    }
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, false, &[], &[&item.template_id])
                        .await?;
                    if item.version != expected_version {
                        return Err(TxFailure::Domain(EconomyError::StaleVersion {
                            entity_id: instance_id.to_string(),
                            expected: expected_version,
                            actual: item.version,
                        }));
                    }
                    item.ensure_unlocked(now)?;

                    let subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, actor_account, now)
                        .await?;
                    self.engine
                        .emit_lazy_unlock_if_expired_in_tx(&mut tx, &item, subj, tx_id, corr, now)
                        .await?;

                    let new_meta = apply_metadata_patch(&item.metadata, patch_ref);
                    let qty = affect_quantity.unwrap_or(item.quantity);
                    let before = Some(item_event_snapshot(&item, subj));
                    let subj_str = subj.to_string();

                    let result = if qty == item.quantity {
                        let upd = self.engine.sql(
                            "UPDATE {{S}}.item_instances \
                             SET metadata = $2, lock_kind = NULL, lock_ref = NULL, lock_expires_at = NULL, version = version + 1 \
                             WHERE instance_id = $1",
                        );
                        stmt::query(&upd)
                            .bind(instance_id.as_uuid())
                            .bind(&new_meta)
                            .execute(&mut *tx)
                            .await?;
                        let mut updated = item;
                        updated.metadata = new_meta;
                        updated.lock = None;
                        updated.version += 1;

                        self.engine
                            .append_event_in_tx(
                                &mut tx,
                                realm_id,
                                tx_id,
                                corr,
                                None,
                                Some(idempotency_key),
                                Some(&subj_str),
                                None,
                                EventSource::PlayerRpc,
                                EventType::ItemMetadataPatched,
                                None,
                                before,
                                Some(item_event_snapshot(&updated, subj)),
                                &[
                                    EntityRef::new(EntityType::Item, instance_id.to_string()),
                                    EntityRef::new(EntityType::Account, subj_str.clone()),
                                ],
                                now,
                            )
                            .await?;
                        updated
                    } else {
                        let remaining =
                            validate_split_or_consume(instance_id, item.quantity, qty, false)?;
                        let child_id = InstanceId::new_v7(now);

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

                        let ins = self.engine.sql(
                            "INSERT INTO {{S}}.item_instances \
                             (instance_id, realm_id, template_id, account_id, character_id, container_id, \
                              quantity, binding_policy, lock_kind, lock_ref, lock_expires_at, version, metadata) \
                             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULL, NULL, NULL, 1, $9)",
                        );
                        stmt::query(&ins)
                            .bind(child_id.as_uuid())
                            .bind(item.realm_id.as_str())
                            .bind(item.template_id.as_str())
                            .bind(item.account_id.as_str())
                            .bind(item.character_id.as_ref().map(CharacterId::as_str))
                            .bind(item.container_id.as_str())
                            .bind(qty)
                            .bind(item.binding_policy.as_str())
                            .bind(&new_meta)
                            .execute(&mut *tx)
                            .await?;

                        let child = ItemInstance {
                            instance_id: child_id,
                            realm_id: item.realm_id,
                            template_id: item.template_id,
                            account_id: item.account_id,
                            character_id: item.character_id,
                            container_id: item.container_id,
                            quantity: qty,
                            binding_policy: item.binding_policy,
                            lock: None,
                            version: 1,
                            metadata: new_meta,
                        };
                        self.engine
                            .append_event_in_tx(
                                &mut tx,
                                realm_id,
                                tx_id,
                                corr,
                                None,
                                Some(idempotency_key),
                                Some(&subj_str),
                                None,
                                EventSource::PlayerRpc,
                                EventType::ItemMetadataPatched,
                                None,
                                before,
                                Some(json!({
                                    "child": item_event_snapshot(&child, subj),
                                    "parent_instance_id": instance_id
                                })),
                                &[
                                    EntityRef::new(EntityType::Item, instance_id.to_string()),
                                    EntityRef::new(EntityType::Item, child_id.to_string()),
                                    EntityRef::new(EntityType::Account, subj_str.clone()),
                                ],
                                now,
                            )
                            .await?;
                        child
                    };

                    Ok((tx, result))
                },
            )
            .await
    }

    /// Places a reason-tagged, reference-bound, optionally expiring custom lock on an item.
    #[allow(clippy::too_many_arguments)]
    pub async fn lock_item(
        &self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        instance_id: InstanceId,
        kind: LockKind,
        lock_ref: &LockRef,
        expires_at: Option<DateTime<Utc>>,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ItemInstance> {
        let payload = json!({
            "realm_id": realm_id, "actor": actor_account, "instance_id": instance_id,
            "kind": &kind, "lock_ref": lock_ref, "expires_at": expires_at
        });
        let kind_ref = &kind;
        self.engine
            .run_idempotent_player_op(
                "lock_item",
                realm_id,
                idempotency_key,
                &payload,
                actor_account,
                Some(EntityType::Item),
                Some(instance_id.to_string()),
                |mut tx, now, tx_id, corr| async move {
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, false, &[actor_account], &[])
                        .await?;
                    let kind = kind_ref.clone().for_custom_lock()?;
                    if let Some(exp) = expires_at
                        && exp <= now
                    {
                        return Err(TxFailure::Domain(EconomyError::InvalidInput {
                            field: "expires_at".to_string(),
                            reason: "lock expiration must be in the future".to_string(),
                        }));
                    }

                    let mut locked = self
                        .engine
                        .lock_items_ordered_in_tx(&mut tx, realm_id, &[instance_id])
                        .await?;
                    let item = locked
                        .remove(&instance_id)
                        .ok_or_else(|| EconomyError::NotFound {
                            entity_type: "item".to_string(),
                            entity_id: instance_id.to_string(),
                        })?;
                    if &item.account_id != actor_account {
                        return Err(TxFailure::Domain(EconomyError::UnauthorizedOwner {
                            entity_id: instance_id.to_string(),
                            expected_account: item.account_id.to_string(),
                            actual_account: actor_account.to_string(),
                        }));
                    }
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, false, &[], &[&item.template_id])
                        .await?;
                    item.ensure_unlocked(now)?;

                    let subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, actor_account, now)
                        .await?;
                    self.engine
                        .emit_lazy_unlock_if_expired_in_tx(&mut tx, &item, subj, tx_id, corr, now)
                        .await?;

                    let upd = self.engine.sql(
                        "UPDATE {{S}}.item_instances \
                         SET lock_kind = $2, lock_ref = $3, lock_expires_at = $4, version = version + 1 \
                         WHERE instance_id = $1",
                    );
                    stmt::query(&upd)
                        .bind(instance_id.as_uuid())
                        .bind(kind.to_db_str())
                        .bind(lock_ref.as_str())
                        .bind(expires_at)
                        .execute(&mut *tx)
                        .await?;

                    let mut updated = item;
                    updated.lock = Some(ItemLock {
                        kind,
                        lock_ref: lock_ref.clone(),
                        expires_at,
                    });
                    updated.version += 1;

                    let subj_str = subj.to_string();
                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(&subj_str),
                            None,
                            EventSource::PlayerRpc,
                            EventType::ItemLocked,
                            None,
                            None,
                            Some(item_event_snapshot(&updated, subj)),
                            &[
                                EntityRef::new(EntityType::Item, instance_id.to_string()),
                                EntityRef::new(EntityType::Account, subj_str.clone()),
                            ],
                            now,
                        )
                        .await?;
                    Ok((tx, updated))
                },
            )
            .await
    }

    /// Binds a bind-on-equip item to the character equipping it. Call it when the item is equipped.
    ///
    /// Equipping an item already bound to `character_id` again changes nothing. An item held in an
    /// account-wide container is assigned to the character.
    pub async fn bind_item(
        &self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        instance_id: InstanceId,
        character_id: &CharacterId,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ItemInstance> {
        let payload = json!({
            "realm_id": realm_id, "actor": actor_account, "instance_id": instance_id,
            "character_id": character_id
        });
        self.engine
            .run_idempotent_player_op(
                "bind_item",
                realm_id,
                idempotency_key,
                &payload,
                actor_account,
                Some(EntityType::Item),
                Some(instance_id.to_string()),
                |mut tx, now, tx_id, corr| async move {
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, false, &[actor_account], &[])
                        .await?;
                    let mut locked = self
                        .engine
                        .lock_items_ordered_in_tx(&mut tx, realm_id, &[instance_id])
                        .await?;
                    let item = locked
                        .remove(&instance_id)
                        .ok_or_else(|| EconomyError::NotFound {
                            entity_type: "item".to_string(),
                            entity_id: instance_id.to_string(),
                        })?;
                    if &item.account_id != actor_account {
                        return Err(TxFailure::Domain(EconomyError::UnauthorizedOwner {
                            entity_id: instance_id.to_string(),
                            expected_account: item.account_id.to_string(),
                            actual_account: actor_account.to_string(),
                        }));
                    }
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, false, &[], &[&item.template_id])
                        .await?;
                    item.ensure_unlocked(now)?;
                    let rule = self
                        .engine
                        .load_template_rule_in_tx(&mut tx, realm_id, &item.template_id)
                        .await?;
                    if !validate_bind_on_equip(&item, character_id, rule.as_ref())? {
                        return Ok((tx, item));
                    }

                    let subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, actor_account, now)
                        .await?;
                    self.engine
                        .emit_lazy_unlock_if_expired_in_tx(&mut tx, &item, subj, tx_id, corr, now)
                        .await?;
                    let before = item_event_snapshot(&item, subj);
                    let mut updated = item;
                    updated.binding_policy = BindingPolicy::CharacterBound;
                    updated.character_id = Some(character_id.clone());
                    updated.lock = None;
                    updated.version += 1;
                    stmt::query(&self.engine.sql(
                        "UPDATE {{S}}.item_instances \
                         SET binding_policy = $2, character_id = $3, \
                             lock_kind = NULL, lock_ref = NULL, lock_expires_at = NULL, version = version + 1 \
                         WHERE instance_id = $1",
                    ))
                    .bind(instance_id.as_uuid())
                    .bind(updated.binding_policy.as_str())
                    .bind(character_id.as_str())
                    .execute(&mut *tx)
                    .await?;

                    let subj_str = subj.to_string();
                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(&subj_str),
                            Some(character_id),
                            EventSource::PlayerRpc,
                            EventType::ItemBound,
                            None,
                            Some(before),
                            Some(item_event_snapshot(&updated, subj)),
                            &[
                                EntityRef::new(EntityType::Item, instance_id.to_string()),
                                EntityRef::new(EntityType::Account, subj_str.clone()),
                            ],
                            now,
                        )
                        .await?;
                    Ok((tx, updated))
                },
            )
            .await
    }

    /// Releases a non-trade lock when `lock_ref` matches the stored lock owner.
    pub async fn unlock_item(
        &self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        instance_id: InstanceId,
        lock_ref: &LockRef,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ItemInstance> {
        let payload = json!({
            "realm_id": realm_id, "actor": actor_account, "instance_id": instance_id, "lock_ref": lock_ref
        });
        self.engine
            .run_idempotent_player_op(
                "unlock_item",
                realm_id,
                idempotency_key,
                &payload,
                actor_account,
                Some(EntityType::Item),
                Some(instance_id.to_string()),
                |mut tx, now, tx_id, corr| async move {
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, false, &[actor_account], &[])
                        .await?;
                    let mut locked = self
                        .engine
                        .lock_items_ordered_in_tx(&mut tx, realm_id, &[instance_id])
                        .await?;
                    let item = locked
                        .remove(&instance_id)
                        .ok_or_else(|| EconomyError::NotFound {
                            entity_type: "item".to_string(),
                            entity_id: instance_id.to_string(),
                        })?;
                    if &item.account_id != actor_account {
                        return Err(TxFailure::Domain(EconomyError::UnauthorizedOwner {
                            entity_id: instance_id.to_string(),
                            expected_account: item.account_id.to_string(),
                            actual_account: actor_account.to_string(),
                        }));
                    }
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, false, &[], &[&item.template_id])
                        .await?;
                    let active = item
                        .active_lock_at(now)
                        .ok_or(EconomyError::ItemNotLocked { instance_id })?;
                    if active.kind == LockKind::Trade
                        || active.kind == LockKind::Auction
                        || &active.lock_ref != lock_ref
                    {
                        return Err(TxFailure::Domain(EconomyError::LockOwnerMismatch {
                            instance_id,
                            expected_ref: active.lock_ref.to_string(),
                            actual_ref: lock_ref.to_string(),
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
                        .ensure_subject_in_tx(&mut tx, realm_id, actor_account, now)
                        .await?;
                    let mut updated = item;
                    updated.lock = None;
                    updated.version += 1;

                    let subj_str = subj.to_string();
                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(&subj_str),
                            None,
                            EventSource::PlayerRpc,
                            EventType::ItemUnlocked,
                            None,
                            None,
                            Some(item_event_snapshot(&updated, subj)),
                            &[
                                EntityRef::new(EntityType::Item, instance_id.to_string()),
                                EntityRef::new(EntityType::Account, subj_str.clone()),
                            ],
                            now,
                        )
                        .await?;
                    Ok((tx, updated))
                },
            )
            .await
    }

    /// Atomically transfers currency using spend-priority splitting across buckets,
    /// preserving exact `(bucket, expires_at)` on recipient accounts, rejecting self-transfers,
    /// and locking all sender & recipient currency rows in ONE canonical `account_key ASC` query.
    #[allow(clippy::too_many_arguments)]
    pub async fn transfer_currency(
        &self,
        realm_id: &RealmId,
        from_account: &AccountId,
        from_character: Option<&CharacterId>,
        to_account: &AccountId,
        to_character: Option<&CharacterId>,
        currency_id: &CurrencyId,
        amount: i64,
        priority: SpendPriority,
        idempotency_key: &IdempotencyKey,
    ) -> Result<PgCurrencyTransferResult> {
        let payload = json!({
            "realm_id": realm_id, "from": from_account, "from_char": from_character,
            "to": to_account, "to_char": to_character, "currency": currency_id,
            "amount": amount, "priority": priority
        });
        self.engine
            .run_idempotent_player_op(
                "transfer_currency",
                realm_id,
                idempotency_key,
                &payload,
                from_account,
                Some(EntityType::Account),
                Some(from_account.to_string()),
                |mut tx, now, tx_id, corr| async move {
                    if from_account == to_account && from_character == to_character {
                        return Err(TxFailure::Domain(EconomyError::InvalidInput {
                            field: "to_account".to_string(),
                            reason:
                                "cannot transfer currency to the exact same account and character"
                                    .to_string(),
                        }));
                    }
                    self.engine
                        .check_breakers_in_tx(
                            &mut tx,
                            realm_id,
                            from_account != to_account,
                            &[from_account],
                            &[],
                        )
                        .await?;

                    let (from_subj, to_subj) = self
                        .engine
                        .ensure_subject_pair_in_tx(
                            &mut tx,
                            realm_id,
                            from_account,
                            to_account,
                            now,
                        )
                        .await?;
                    let from_owner = from_subj.to_string();
                    let to_owner = to_subj.to_string();

                    // Step 1 (unlocked pre-read): discover sender's spendable buckets so we can
                    // ensure recipient's matching (bucket, expires_at) accounts exist BEFORE taking
                    // a single canonical ORDER BY account_key ASC FOR UPDATE lock over both sides.
                    let cand_sql = self.engine.sql(
                        "SELECT bucket, expires_at FROM {{S}}.currency_accounts \
                         WHERE realm_id = $1 AND account_id = $2 \
                           AND (($3::TEXT IS NULL AND character_id IS NULL) OR character_id = $3) \
                           AND currency_id = $4 AND balance > 0 \
                           AND (expires_at IS NULL OR expires_at > $5)",
                    );
                    let cand_rows = stmt::query(&cand_sql)
                        .bind(realm_id.as_str())
                        .bind(&from_owner)
                        .bind(from_character.map(CharacterId::as_str))
                        .bind(currency_id.as_str())
                        .bind(now)
                        .fetch_all(&mut *tx)
                        .await?;

                    let buckets = cand_rows
                        .iter()
                        .map(|r| {
                            let bucket: CurrencyBucket =
                                r.try_get::<String, _>("bucket")?.parse()?;
                            Ok((bucket, r.try_get("expires_at")?))
                        })
                        .collect::<TxResult<Vec<_>>>()?;
                    self.engine
                        .ensure_wallet_buckets_in_tx(
                            &mut tx,
                            realm_id,
                            &to_owner,
                            to_character,
                            currency_id,
                            &buckets,
                        )
                        .await?;

                    // Step 2: ONE single canonical FOR UPDATE lock covering BOTH sender & recipient
                    // buckets in strict account_key ASC order (deadlock-free under A->B & B->A!).
                    let lock_sql = self.engine.sql(
                        "SELECT account_key, realm_id, account_id, character_id, currency_id, bucket, \
                                expires_at, balance, allow_negative, version \
                         FROM {{S}}.currency_accounts \
                         WHERE realm_id = $1 AND currency_id = $2 \
                           AND ( \
                                (account_id = $3 AND (($4::TEXT IS NULL AND character_id IS NULL) OR character_id = $4)) \
                             OR (account_id = $5 AND (($6::TEXT IS NULL AND character_id IS NULL) OR character_id = $6)) \
                           ) \
                         ORDER BY account_key ASC \
                         FOR UPDATE",
                    );
                    let rows = stmt::query(&lock_sql)
                        .bind(realm_id.as_str())
                        .bind(currency_id.as_str())
                        .bind(&from_owner)
                        .bind(from_character.map(CharacterId::as_str))
                        .bind(&to_owner)
                        .bind(to_character.map(CharacterId::as_str))
                        .fetch_all(&mut *tx)
                        .await?;

                    let mut locked_map: BTreeMap<String, CurrencyAccount> = BTreeMap::new();
                    let mut sender_buckets: Vec<CurrencyAccount> = Vec::new();
                    for row in rows {
                        let acc = decode_currency_row(&row)?;
                        if acc.account_id.as_str() == from_owner
                            && acc.character_id.as_ref() == from_character
                        {
                            sender_buckets.push(acc.clone());
                        }
                        locked_map.insert(acc.account_key.clone(), acc);
                    }

                    let splits = plan_spend_split(
                        &sender_buckets,
                        from_account,
                        currency_id,
                        amount,
                        priority,
                        now,
                    )?;

                    let mut postings = Vec::with_capacity(splits.len() * 2);
                    let mut missing_dest = false;
                    for leg in &splits {
                        let to_key = player_currency_account_key(
                            realm_id,
                            &to_owner,
                            to_character,
                            currency_id,
                            leg.bucket,
                            leg.expires_at,
                        );
                        if !locked_map.contains_key(&to_key) {
                            missing_dest = true;
                            break;
                        }
                        postings.push(CurrencyPosting {
                            account_key: leg.source_account_key.clone(),
                            delta: -leg.amount,
                        });
                        postings.push(CurrencyPosting {
                            account_key: to_key,
                            delta: leg.amount,
                        });
                    }
                    if missing_dest {
                        // Rare race: a concurrent grant created a brand-new sender bucket between
                        // Step 1 and Step 2; retry cleanly so the new dest row is locked in order.
                        return Err(TxFailure::Retryable(
                            "concurrent sender bucket appeared; retrying lock pass".to_string(),
                        ));
                    }

                    let batches = vec![(currency_id.clone(), postings.clone())];
                    self.engine
                        .apply_postings_on_locked_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            &batches,
                            &locked_map,
                            now,
                        )
                        .await?;

                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(&from_owner),
                            from_character,
                            EventSource::PlayerRpc,
                            EventType::CurrencyTransferred,
                            None,
                            None,
                            Some(json!({ "currency_id": currency_id, "amount": amount, "postings": &postings })),
                            &[
                                EntityRef::new(EntityType::Account, from_owner.clone()),
                                EntityRef::new(EntityType::Account, to_owner),
                            ],
                            now,
                        )
                        .await?;

                    Ok((tx, PgCurrencyTransferResult { tx_id, postings }))
                },
            )
            .await
    }

    /// Opens a revision-locked P2P trade session delivering items into the default receive
    /// container.
    ///
    /// `ttl` may not exceed `PgConfig::max_trade_ttl`. The trade occupies a slot of the
    /// initiator's open-trade cap at once, and one of the counterparty's from their first offer
    /// or confirmation.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_trade(
        &self,
        realm_id: &RealmId,
        initiator_account: &AccountId,
        initiator_character: Option<&CharacterId>,
        counterparty_account: &AccountId,
        counterparty_character: Option<&CharacterId>,
        ttl: Duration,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        let default_recv = self.engine.config.default_trade_receive_container.clone();
        self.open_trade_with_containers(
            realm_id,
            initiator_account,
            initiator_character,
            &default_recv,
            counterparty_account,
            counterparty_character,
            &default_recv,
            ttl,
            idempotency_key,
        )
        .await
    }

    /// Opens a revision-locked P2P trade session with explicit per-side receive containers.
    #[allow(clippy::too_many_arguments)]
    pub async fn open_trade_with_containers(
        &self,
        realm_id: &RealmId,
        initiator_account: &AccountId,
        initiator_character: Option<&CharacterId>,
        initiator_receive_container: &ContainerId,
        counterparty_account: &AccountId,
        counterparty_character: Option<&CharacterId>,
        counterparty_receive_container: &ContainerId,
        ttl: Duration,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        let payload = json!({
            "realm_id": realm_id, "init": initiator_account, "init_char": initiator_character,
            "init_recv": initiator_receive_container,
            "other": counterparty_account, "other_char": counterparty_character,
            "other_recv": counterparty_receive_container, "ttl_ms": ttl.num_milliseconds()
        });
        self.engine
            .run_idempotent_player_op(
                "open_trade",
                realm_id,
                idempotency_key,
                &payload,
                initiator_account,
                Some(EntityType::Account),
                Some(initiator_account.to_string()),
                |mut tx, now, tx_id, corr| async move {
                    self.engine
                        .check_breakers_in_tx(
                            &mut tx,
                            realm_id,
                            true,
                            &[initiator_account, counterparty_account],
                            &[],
                        )
                        .await?;

                    let expires_at =
                        trade_deadline(now, ttl, self.engine.config.max_trade_ttl)?;
                    self.claim_trade_slot_in_tx(
                        &mut tx,
                        realm_id,
                        initiator_account,
                        initiator_character,
                        now,
                    )
                    .await?;

                    let trade_id = TradeId::new_v7(now);
                    let session = TradeSession::open(
                        trade_id,
                        realm_id.clone(),
                        initiator_account.clone(),
                        initiator_character.cloned(),
                        initiator_receive_container.clone(),
                        counterparty_account.clone(),
                        counterparty_character.cloned(),
                        counterparty_receive_container.clone(),
                        now,
                        expires_at,
                    )?;

                    let ins = self.engine.sql(
                        "INSERT INTO {{S}}.trade_sessions \
                         (trade_id, realm_id, revision, status, expires_at, created_at, \
                          initiator_account_id, initiator_character_id, initiator_receive_container, initiator_confirmed, \
                          counterparty_account_id, counterparty_character_id, counterparty_receive_container, counterparty_confirmed) \
                         VALUES ($1, $2, 1, 'open', $3, $4, $5, $6, $7, FALSE, $8, $9, $10, FALSE)",
                    );
                    stmt::query(&ins)
                        .bind(trade_id.as_uuid())
                        .bind(realm_id.as_str())
                        .bind(session.expires_at)
                        .bind(now)
                        .bind(initiator_account.as_str())
                        .bind(initiator_character.map(CharacterId::as_str))
                        .bind(initiator_receive_container.as_str())
                        .bind(counterparty_account.as_str())
                        .bind(counterparty_character.map(CharacterId::as_str))
                        .bind(counterparty_receive_container.as_str())
                        .execute(&mut *tx)
                        .await?;

                    let init_subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, initiator_account, now)
                        .await?;
                    let other_subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, counterparty_account, now)
                        .await?;
                    let init_str = init_subj.to_string();
                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(&init_str),
                            initiator_character,
                            EventSource::PlayerRpc,
                            EventType::TradeOpened,
                            None,
                            None,
                            Some(trade_event_snapshot(&session, init_subj, other_subj)),
                            &[
                                EntityRef::new(EntityType::Trade, trade_id.to_string()),
                                EntityRef::new(EntityType::Account, init_str.clone()),
                                EntityRef::new(EntityType::Account, other_subj.to_string()),
                            ],
                            now,
                        )
                        .await?;
                    Ok((tx, session))
                },
            )
            .await
    }

    /// Adds an item to an open trade (locking `trade_sessions` -> `item_instances`),
    /// enforcing character ownership, resetting confirmations, bumping revision, and emitting
    /// `TradeItemAdded`, `TradeRevisionBumped`, and conditional `TradeUnconfirmed`.
    pub async fn add_trade_item(
        &self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        trade_id: TradeId,
        instance_id: InstanceId,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        let payload = json!({
            "realm_id": realm_id, "actor": actor_account, "trade_id": trade_id, "instance_id": instance_id
        });
        self.engine
            .run_idempotent_player_op(
                "add_trade_item",
                realm_id,
                idempotency_key,
                &payload,
                actor_account,
                Some(EntityType::Trade),
                Some(trade_id.to_string()),
                |mut tx, _now, tx_id, corr| async move {
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, true, &[actor_account], &[])
                        .await?;

                    // Global lock order: trade_sessions BEFORE item_instances.
                    let mut trade = self
                        .engine
                        .lock_trade_in_tx(&mut tx, realm_id, trade_id)
                        .await?;
                    let now = self.engine.refresh_now(&mut tx).await?;
                    let is_init = trade.side_index(actor_account)?;
                    let actor_char = if is_init {
                        trade.initiator.character_id.clone()
                    } else {
                        trade.counterparty.character_id.clone()
                    };
                    let counterparty = trade.other_side(actor_account)?.clone();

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
                    if &item.account_id != actor_account || item.character_id != actor_char {
                        return Err(TxFailure::Domain(EconomyError::UnauthorizedOwner {
                            entity_id: instance_id.to_string(),
                            expected_account: item.account_id.to_string(),
                            actual_account: actor_account.to_string(),
                        }));
                    }
                    item.ensure_unlocked(now)?;
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, false, &[], &[&item.template_id])
                        .await?;
                    let rule = self
                        .engine
                        .load_template_rule_in_tx(&mut tx, realm_id, &item.template_id)
                        .await?;
                    validate_transfer_binding(
                        &item,
                        &counterparty.account_id,
                        counterparty.character_id.as_ref(),
                        rule.as_ref(),
                    )?;

                    self.ensure_may_engage_in_tx(&mut tx, &trade, actor_account, now)
                        .await?;
                    let mutation = trade.add_item(actor_account, instance_id, now)?;
                    let side_str = if is_init { "initiator" } else { "counterparty" };

                    let actor_subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, actor_account, now)
                        .await?;
                    self.engine
                        .emit_lazy_unlock_if_expired_in_tx(&mut tx, &item, actor_subj, tx_id, corr, now)
                        .await?;

                    let lock_sql = self.engine.sql(
                        "UPDATE {{S}}.item_instances \
                         SET lock_kind = 'trade', lock_ref = $2, lock_expires_at = NULL, version = version + 1 \
                         WHERE instance_id = $1",
                    );
                    stmt::query(&lock_sql)
                        .bind(instance_id.as_uuid())
                        .bind(trade_id.to_string())
                        .execute(&mut *tx)
                        .await?;

                    let ins_offer = self.engine.sql(
                        "INSERT INTO {{S}}.trade_item_offers (trade_id, side, instance_id) VALUES ($1, $2, $3)",
                    );
                    stmt::query(&ins_offer)
                        .bind(trade_id.as_uuid())
                        .bind(side_str)
                        .bind(instance_id.as_uuid())
                        .execute(&mut *tx)
                        .await?;

                    let upd_trade = self.engine.sql(
                        "UPDATE {{S}}.trade_sessions \
                         SET revision = $2, initiator_confirmed = FALSE, counterparty_confirmed = FALSE, \
                             counterparty_engaged = $3 \
                         WHERE trade_id = $1",
                    );
                    stmt::query(&upd_trade)
                        .bind(trade_id.as_uuid())
                        .bind(trade.revision)
                        .bind(trade.counterparty.engaged)
                        .execute(&mut *tx)
                        .await?;

                    let actor_str = actor_subj.to_string();
                    let parent_ev = self
                        .engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(&actor_str),
                            actor_char.as_ref(),
                            EventSource::PlayerRpc,
                            EventType::TradeItemAdded,
                            None,
                            Some(json!({ "revision": mutation.old_revision })),
                            Some(json!({ "revision": mutation.new_revision, "instance_id": instance_id })),
                            &[
                                EntityRef::new(EntityType::Trade, trade_id.to_string()),
                                EntityRef::new(EntityType::Item, instance_id.to_string()),
                                EntityRef::new(EntityType::Account, actor_str.clone()),
                            ],
                            now,
                        )
                        .await?;

                    self.engine
                        .append_trade_revision_events_in_tx(
                            &mut tx,
                            realm_id,
                            trade_id,
                            actor_subj,
                            tx_id,
                            corr,
                            parent_ev,
                            Some(idempotency_key),
                            mutation,
                            now,
                        )
                        .await?;

                    Ok((tx, trade))
                },
            )
            .await
    }

    /// Removes an offered item from a trade, enforcing breakers, unlocking it, bumping revision,
    /// and emitting `TradeItemRemoved`, `TradeRevisionBumped`, and conditional `TradeUnconfirmed`.
    pub async fn remove_trade_item(
        &self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        trade_id: TradeId,
        instance_id: InstanceId,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        let payload = json!({
            "realm_id": realm_id, "actor": actor_account, "trade_id": trade_id, "instance_id": instance_id
        });
        self.engine
            .run_idempotent_player_op(
                "remove_trade_item",
                realm_id,
                idempotency_key,
                &payload,
                actor_account,
                Some(EntityType::Trade),
                Some(trade_id.to_string()),
                |mut tx, _now, tx_id, corr| async move {
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, true, &[actor_account], &[])
                        .await?;

                    let mut trade = self
                        .engine
                        .lock_trade_in_tx(&mut tx, realm_id, trade_id)
                        .await?;
                    let now = self.engine.refresh_now(&mut tx).await?;
                    let mutation = trade.remove_item(actor_account, instance_id, now)?;

                    let _locked = self
                        .engine
                        .lock_items_ordered_in_tx(&mut tx, realm_id, &[instance_id])
                        .await?;

                    let del_offer = self.engine.sql(
                        "DELETE FROM {{S}}.trade_item_offers WHERE trade_id = $1 AND instance_id = $2",
                    );
                    stmt::query(&del_offer)
                        .bind(trade_id.as_uuid())
                        .bind(instance_id.as_uuid())
                        .execute(&mut *tx)
                        .await?;

                    let unlock_sql = self.engine.sql(
                        "UPDATE {{S}}.item_instances \
                         SET lock_kind = NULL, lock_ref = NULL, lock_expires_at = NULL, version = version + 1 \
                         WHERE instance_id = $1",
                    );
                    stmt::query(&unlock_sql)
                        .bind(instance_id.as_uuid())
                        .execute(&mut *tx)
                        .await?;

                    let upd_trade = self.engine.sql(
                        "UPDATE {{S}}.trade_sessions \
                         SET revision = $2, initiator_confirmed = FALSE, counterparty_confirmed = FALSE, \
                             counterparty_engaged = $3 \
                         WHERE trade_id = $1",
                    );
                    stmt::query(&upd_trade)
                        .bind(trade_id.as_uuid())
                        .bind(trade.revision)
                        .bind(trade.counterparty.engaged)
                        .execute(&mut *tx)
                        .await?;

                    let actor_subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, actor_account, now)
                        .await?;
                    let actor_str = actor_subj.to_string();
                    let parent_ev = self
                        .engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(&actor_str),
                            None,
                            EventSource::PlayerRpc,
                            EventType::TradeItemRemoved,
                            None,
                            Some(json!({ "revision": mutation.old_revision })),
                            Some(json!({ "revision": mutation.new_revision, "instance_id": instance_id })),
                            &[
                                EntityRef::new(EntityType::Trade, trade_id.to_string()),
                                EntityRef::new(EntityType::Item, instance_id.to_string()),
                                EntityRef::new(EntityType::Account, actor_str.clone()),
                            ],
                            now,
                        )
                        .await?;

                    self.engine
                        .append_trade_revision_events_in_tx(
                            &mut tx,
                            realm_id,
                            trade_id,
                            actor_subj,
                            tx_id,
                            corr,
                            parent_ev,
                            Some(idempotency_key),
                            mutation,
                            now,
                        )
                        .await?;

                    Ok((tx, trade))
                },
            )
            .await
    }

    /// Sets escrowed currency offered by `actor_account` on `trade_id`, tracking exact bucket legs
    /// and locking the escrow account + all of `actor_account`'s buckets in ONE canonical
    /// `ORDER BY account_key ASC FOR UPDATE` query (eliminating AB-BA lock-order inversions).
    #[allow(clippy::too_many_arguments)]
    pub async fn set_trade_currency(
        &self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        trade_id: TradeId,
        currency_id: &CurrencyId,
        amount: i64,
        priority: SpendPriority,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        let payload = json!({
            "realm_id": realm_id, "actor": actor_account, "trade_id": trade_id,
            "currency": currency_id, "amount": amount, "priority": priority
        });
        self.engine
            .run_idempotent_player_op(
                "set_trade_currency",
                realm_id,
                idempotency_key,
                &payload,
                actor_account,
                Some(EntityType::Trade),
                Some(trade_id.to_string()),
                |mut tx, _now, tx_id, corr| async move {
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, true, &[actor_account], &[])
                        .await?;

                    let mut trade = self
                        .engine
                        .lock_trade_in_tx(&mut tx, realm_id, trade_id)
                        .await?;
                    let now = self.engine.refresh_now(&mut tx).await?;
                    let is_init = trade.side_index(actor_account)?;
                    let side_str = if is_init { "initiator" } else { "counterparty" };
                    let actor_char = if is_init {
                        trade.initiator.character_id.clone()
                    } else {
                        trade.counterparty.character_id.clone()
                    };
                    if amount > 0 {
                        self.ensure_may_engage_in_tx(&mut tx, &trade, actor_account, now)
                            .await?;
                    }
                    let (prev_amt, mutation) =
                        trade.set_currency(actor_account, currency_id.clone(), amount, now)?;

                    let actor_subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, actor_account, now)
                        .await?;
                    let actor_owner = actor_subj.to_string();
                    let delta = amount - prev_amt;
                    let escrow_key = escrow_trade_account_key(realm_id, trade_id, currency_id);

                    self.engine
                        .ensure_currency_account_in_tx(
                            &mut tx,
                            &escrow_key,
                            realm_id,
                            "escrow",
                            None,
                            currency_id,
                            CurrencyBucket::Free,
                            None,
                            false,
                        )
                        .await?;

                    if delta != 0 {
                        // Lock BOTH the escrow account AND all of actor_subj's buckets for this
                        // currency in ONE single ORDER BY account_key ASC FOR UPDATE query!
                        let lock_sql = self.engine.sql(
                            "SELECT account_key, realm_id, account_id, character_id, currency_id, bucket, \
                                    expires_at, balance, allow_negative, version \
                             FROM {{S}}.currency_accounts \
                             WHERE account_key = $1 \
                                OR (realm_id = $2 AND account_id = $3 \
                                    AND (($4::TEXT IS NULL AND character_id IS NULL) OR character_id = $4) \
                                    AND currency_id = $5) \
                             ORDER BY account_key ASC \
                             FOR UPDATE",
                        );
                        let rows = stmt::query(&lock_sql)
                            .bind(&escrow_key)
                            .bind(realm_id.as_str())
                            .bind(&actor_owner)
                            .bind(actor_char.as_ref().map(CharacterId::as_str))
                            .bind(currency_id.as_str())
                            .fetch_all(&mut *tx)
                            .await?;

                        let mut locked_map: BTreeMap<String, CurrencyAccount> = BTreeMap::new();
                        let mut sender_buckets: Vec<CurrencyAccount> = Vec::new();
                        for row in rows {
                            let acc = decode_currency_row(&row)?;
                            if acc.account_id.as_str() == actor_owner
                                && acc.character_id == actor_char
                            {
                                sender_buckets.push(acc.clone());
                            }
                            locked_map.insert(acc.account_key.clone(), acc);
                        }

                        if delta > 0 {
                            let splits = plan_spend_split_outliving(
                                &sender_buckets,
                                actor_account,
                                currency_id,
                                delta,
                                priority,
                                now,
                                Some(trade.expires_at),
                            )?;
                            let mut postings = Vec::with_capacity(splits.len() + 1);
                            for leg in &splits {
                                postings.push(CurrencyPosting {
                                    account_key: leg.source_account_key.clone(),
                                    delta: -leg.amount,
                                });
                            }
                            postings.push(CurrencyPosting {
                                account_key: escrow_key,
                                delta,
                            });

                            let batches = vec![(currency_id.clone(), postings)];
                            self.engine
                                .apply_postings_on_locked_in_tx(
                                    &mut tx,
                                    realm_id,
                                    tx_id,
                                    &batches,
                                    &locked_map,
                                    now,
                                )
                                .await?;

                            let side = if is_init {
                                &mut trade.initiator
                            } else {
                                &mut trade.counterparty
                            };
                            let legs_entry = side.escrow_legs.entry(currency_id.clone()).or_default();
                            add_escrow_legs(legs_entry, &splits)?;
                            self.engine
                                .replace_escrow_legs_in_tx(
                                    &mut tx,
                                    trade_id,
                                    side_str,
                                    currency_id,
                                    legs_entry,
                                )
                                .await?;
                        } else {
                            let refund = -delta;
                            let side = if is_init {
                                &mut trade.initiator
                            } else {
                                &mut trade.counterparty
                            };
                            let legs_entry = side.escrow_legs.entry(currency_id.clone()).or_default();
                            let refund_legs = take_refund_legs_by_priority(legs_entry, refund, priority)?;
                            let remaining_legs = legs_entry.clone();
                            if legs_entry.is_empty() {
                                side.escrow_legs.remove(currency_id);
                            }

                            let mut postings = Vec::with_capacity(refund_legs.len() + 1);
                            postings.push(CurrencyPosting {
                                account_key: escrow_key,
                                delta: -refund,
                            });
                            for leg in refund_legs {
                                postings.push(CurrencyPosting {
                                    account_key: leg.source_account_key,
                                    delta: leg.amount,
                                });
                            }
                            let batches = vec![(currency_id.clone(), redirect_refunds(&locked_map, postings))];
                            self.engine
                                .apply_postings_on_locked_in_tx(
                                    &mut tx,
                                    realm_id,
                                    tx_id,
                                    &batches,
                                    &locked_map,
                                    now,
                                )
                                .await?;

                            self.engine
                                .replace_escrow_legs_in_tx(
                                    &mut tx,
                                    trade_id,
                                    side_str,
                                    currency_id,
                                    &remaining_legs,
                                )
                                .await?;
                        }
                    }

                    if amount == 0 {
                        let del = self.engine.sql(
                            "DELETE FROM {{S}}.trade_currency_offers \
                             WHERE trade_id = $1 AND side = $2 AND currency_id = $3",
                        );
                        stmt::query(&del)
                            .bind(trade_id.as_uuid())
                            .bind(side_str)
                            .bind(currency_id.as_str())
                            .execute(&mut *tx)
                            .await?;
                    } else {
                        let upsert = self.engine.sql(
                            "INSERT INTO {{S}}.trade_currency_offers (trade_id, side, currency_id, amount) \
                             VALUES ($1, $2, $3, $4) \
                             ON CONFLICT (trade_id, side, currency_id) DO UPDATE SET amount = EXCLUDED.amount",
                        );
                        stmt::query(&upsert)
                            .bind(trade_id.as_uuid())
                            .bind(side_str)
                            .bind(currency_id.as_str())
                            .bind(amount)
                            .execute(&mut *tx)
                            .await?;
                    }

                    let upd_trade = self.engine.sql(
                        "UPDATE {{S}}.trade_sessions \
                         SET revision = $2, initiator_confirmed = FALSE, counterparty_confirmed = FALSE, \
                             counterparty_engaged = $3 \
                         WHERE trade_id = $1",
                    );
                    stmt::query(&upd_trade)
                        .bind(trade_id.as_uuid())
                        .bind(trade.revision)
                        .bind(trade.counterparty.engaged)
                        .execute(&mut *tx)
                        .await?;

                    let parent_ev = self
                        .engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(&actor_owner),
                            actor_char.as_ref(),
                            EventSource::PlayerRpc,
                            EventType::TradeCurrencySet,
                            None,
                            Some(json!({ "amount": prev_amt, "revision": mutation.old_revision })),
                            Some(json!({ "amount": amount, "currency_id": currency_id, "revision": mutation.new_revision })),
                            &[
                                EntityRef::new(EntityType::Trade, trade_id.to_string()),
                                EntityRef::new(EntityType::Account, actor_owner.clone()),
                            ],
                            now,
                        )
                        .await?;

                    self.engine
                        .append_trade_revision_events_in_tx(
                            &mut tx,
                            realm_id,
                            trade_id,
                            actor_subj,
                            tx_id,
                            corr,
                            parent_ev,
                            Some(idempotency_key),
                            mutation,
                            now,
                        )
                        .await?;

                    Ok((tx, trade))
                },
            )
            .await
    }

    /// Confirms `actor_account`'s side for `expected_revision`.
    pub async fn confirm_trade(
        &self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        trade_id: TradeId,
        expected_revision: i64,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        let payload = json!({
            "realm_id": realm_id, "actor": actor_account, "trade_id": trade_id, "expected_revision": expected_revision
        });
        self.engine
            .run_idempotent_player_op(
                "confirm_trade",
                realm_id,
                idempotency_key,
                &payload,
                actor_account,
                Some(EntityType::Trade),
                Some(trade_id.to_string()),
                |mut tx, _now, tx_id, corr| async move {
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, true, &[actor_account], &[])
                        .await?;

                    let mut trade = self
                        .engine
                        .lock_trade_in_tx(&mut tx, realm_id, trade_id)
                        .await?;
                    let now = self.engine.refresh_now(&mut tx).await?;
                    self.ensure_may_engage_in_tx(&mut tx, &trade, actor_account, now)
                        .await?;
                    trade.confirm(actor_account, expected_revision, now)?;

                    let upd = self.engine.sql(
                        "UPDATE {{S}}.trade_sessions \
                         SET initiator_confirmed = $2, counterparty_confirmed = $3, \
                             counterparty_engaged = $4 \
                         WHERE trade_id = $1",
                    );
                    stmt::query(&upd)
                        .bind(trade_id.as_uuid())
                        .bind(trade.initiator.confirmed)
                        .bind(trade.counterparty.confirmed)
                        .bind(trade.counterparty.engaged)
                        .execute(&mut *tx)
                        .await?;

                    let actor_subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, actor_account, now)
                        .await?;
                    let actor_str = actor_subj.to_string();
                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(&actor_str),
                            None,
                            EventSource::PlayerRpc,
                            EventType::TradeConfirmed,
                            None,
                            None,
                            Some(json!({
                                "revision": trade.revision,
                                "both_confirmed": trade.initiator.confirmed && trade.counterparty.confirmed
                            })),
                            &[
                                EntityRef::new(EntityType::Trade, trade_id.to_string()),
                                EntityRef::new(EntityType::Account, actor_str.clone()),
                            ],
                            now,
                        )
                        .await?;
                    Ok((tx, trade))
                },
            )
            .await
    }

    /// Prepares a TOCTOU-safe optimistic trade commit token without holding DB locks across FFI.
    pub async fn prepare_trade_commit(
        &self,
        realm_id: &RealmId,
        trade_id: TradeId,
        expected_revision: i64,
    ) -> Result<PreparedTradeCommitToken> {
        self.engine
            .within_operation_timeout(self.assess_trade_commit(
                realm_id,
                trade_id,
                expected_revision,
            ))
            .await
    }

    async fn assess_trade_commit(
        &self,
        realm_id: &RealmId,
        trade_id: TradeId,
        expected_revision: i64,
    ) -> Result<PreparedTradeCommitToken> {
        let (mut tx, now) = self.engine.begin_read_tx().await?;
        self.engine
            .check_gate_in_tx(&mut tx, realm_id, MarketGate::Trading)
            .await?;

        let sql = self.engine.sql(
            &[
                "SELECT ",
                TRADE_COLUMNS,
                " FROM {{S}}.trade_sessions WHERE realm_id = $1 AND trade_id = $2",
            ]
            .concat(),
        );
        let row = stmt::query(&sql)
            .bind(realm_id.as_str())
            .bind(trade_id.as_uuid())
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_sqlx_error)?
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "trade".to_string(),
                entity_id: trade_id.to_string(),
            })?;
        let trade = self
            .engine
            .hydrate_trade_offers_in_tx(&mut tx, &row)
            .await?;
        trade.validate_commit(expected_revision, now)?;
        self.engine
            .check_breakers_in_tx(
                &mut tx,
                realm_id,
                false,
                &[&trade.initiator.account_id, &trade.counterparty.account_id],
                &[],
            )
            .await?;

        let mut item_versions = BTreeMap::new();
        let ids: Vec<uuid::Uuid> = trade
            .initiator
            .item_offers
            .iter()
            .chain(trade.counterparty.item_offers.iter())
            .map(|id| id.as_uuid())
            .collect();
        if !ids.is_empty() {
            let v_sql = self.engine.sql(
                "SELECT instance_id, version FROM {{S}}.item_instances \
                 WHERE realm_id = $1 AND instance_id = ANY($2)",
            );
            for r in stmt::query(&v_sql)
                .bind(realm_id.as_str())
                .bind(&ids)
                .fetch_all(&mut *tx)
                .await
                .map_err(map_sqlx_error)?
            {
                let iid = InstanceId::from_uuid(r.try_get("instance_id").map_err(map_sqlx_error)?);
                let ver: i64 = r.try_get("version").map_err(map_sqlx_error)?;
                item_versions.insert(iid, ver);
            }
        }
        tx.commit().await.map_err(map_sqlx_error)?;

        self.engine
            .sign_token(PreparedTradeCommitToken {
                token_id: PreparedTokenId::new_v7(now),
                realm_id: realm_id.clone(),
                trade_id,
                expected_revision,
                item_versions,
                issued_at: now,
                expires_at: saturating_deadline(now, self.engine.config.prepared_token_ttl),
                signature: String::new(),
            })
            .await
    }

    /// Atomically commits a confirmed trade at `expected_revision`, moving items into each
    /// recipient's `receive_container` and preserving exact currency bucket provenance.
    pub async fn commit_trade(
        &self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        trade_id: TradeId,
        expected_revision: i64,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        self.commit_trade_with_hook_inner(
            realm_id,
            actor_account,
            trade_id,
            expected_revision,
            None,
            idempotency_key,
            async |_conn, _trade, _items| Ok(()),
        )
        .await
    }

    /// Commits a previously prepared trade token, re-verifying token TTL, revision, and item versions in-tx.
    pub async fn commit_prepared_trade(
        &self,
        actor_account: &AccountId,
        token: &PreparedTradeCommitToken,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        self.engine.verify_token(token).await?;
        self.commit_trade_with_hook_inner(
            &token.realm_id,
            actor_account,
            token.trade_id,
            token.expected_revision,
            Some(token),
            idempotency_key,
            async |_conn, _trade, _items| Ok(()),
        )
        .await
    }

    /// Atomically commits a trade while executing an in-transaction studio sidecar-table hook
    /// (`&mut PgConnection`) so game-specific sidecar tables update in the exact same SQL transaction.
    ///
    /// The hook can run more than once: when PostgreSQL reports a deadlock or serialization
    /// failure, the transaction rolls back and is repeated from the start. Everything written
    /// through the given connection rolls back too, so keep the effects there; anything else
    /// (network calls, files, in-memory state) must tolerate being repeated or undone.
    #[allow(clippy::too_many_arguments)]
    pub async fn commit_trade_with_hook<F>(
        &self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        trade_id: TradeId,
        expected_revision: i64,
        idempotency_key: &IdempotencyKey,
        hook: F,
    ) -> Result<TradeSession>
    where
        F: AsyncFn(
            &mut PgConnection,
            &TradeSession,
            &BTreeMap<InstanceId, ItemInstance>,
        ) -> Result<()>,
    {
        self.engine.prepare_partitions_for_hook().await;
        self.commit_trade_with_hook_inner(
            realm_id,
            actor_account,
            trade_id,
            expected_revision,
            None,
            idempotency_key,
            hook,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn commit_trade_with_hook_inner<F>(
        &self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        trade_id: TradeId,
        expected_revision: i64,
        prepared_token: Option<&PreparedTradeCommitToken>,
        idempotency_key: &IdempotencyKey,
        hook: F,
    ) -> Result<TradeSession>
    where
        F: AsyncFn(
            &mut PgConnection,
            &TradeSession,
            &BTreeMap<InstanceId, ItemInstance>,
        ) -> Result<()>,
    {
        let payload = json!({
            "realm_id": realm_id, "actor": actor_account, "trade_id": trade_id, "expected_revision": expected_revision
        });
        let hook_ref = &hook;
        self.engine
            .run_idempotent_player_op(
                "commit_trade",
                realm_id,
                idempotency_key,
                &payload,
                actor_account,
                Some(EntityType::Trade),
                Some(trade_id.to_string()),
                |mut tx, now, tx_id, corr| async move {
                    if let Some(tok) = prepared_token {
                        tok.ensure_valid_at(now)?;
                        self.engine
                            .spend_token_in_tx(&mut tx, tok.token_id, tok.expires_at)
                            .await?;
                    }
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, true, &[], &[])
                        .await?;

                    // Global lock order:
                    // 1. trade_sessions
                    // 2. item_instances ASC
                    // 3. currency_accounts ASC (ONE single multi-currency pass!)
                    let mut trade = self
                        .engine
                        .lock_trade_in_tx(&mut tx, realm_id, trade_id)
                        .await?;
                    let now = self.engine.refresh_now(&mut tx).await?;
                    trade.side_index(actor_account)?;
                    self.engine
                        .check_breakers_in_tx(
                            &mut tx,
                            realm_id,
                            false,
                            &[&trade.initiator.account_id, &trade.counterparty.account_id],
                            &[],
                        )
                        .await?;

                    trade.validate_commit(expected_revision, now)?;

                    let all_item_ids: Vec<InstanceId> = trade
                        .initiator
                        .item_offers
                        .iter()
                        .chain(trade.counterparty.item_offers.iter())
                        .copied()
                        .collect();
                    let locked_items = self
                        .engine
                        .lock_items_ordered_in_tx(&mut tx, realm_id, &all_item_ids)
                        .await?;

                    // Re-verify versions, locks, frozen templates, and live-patched binding rules.
                    let mut move_plan: Vec<(
                        InstanceId,
                        &AccountId,
                        Option<&CharacterId>,
                        &ContainerId,
                    )> = Vec::with_capacity(all_item_ids.len());
                    for (&iid, dest_side) in trade
                        .initiator
                        .item_offers
                        .iter()
                        .map(|id| (id, &trade.counterparty))
                        .chain(
                            trade
                                .counterparty
                                .item_offers
                                .iter()
                                .map(|id| (id, &trade.initiator)),
                        )
                    {
                        let item = locked_items.get(&iid).ok_or_else(|| EconomyError::NotFound {
                            entity_type: "item".to_string(),
                            entity_id: iid.to_string(),
                        })?;
                        if let Some(&expected) =
                            prepared_token.and_then(|tok| tok.item_versions.get(&iid))
                            && item.version != expected
                        {
                            return Err(TxFailure::Domain(EconomyError::StaleVersion {
                                entity_id: iid.to_string(),
                                expected,
                                actual: item.version,
                            }));
                        }
                        let expected_ref = trade_id.to_string();
                        let lock_ok = item.lock.as_ref().is_some_and(|l| {
                            l.kind == LockKind::Trade && l.lock_ref.as_str() == expected_ref
                        });
                        if !lock_ok {
                            return Err(TxFailure::Domain(EconomyError::LockOwnerMismatch {
                                instance_id: iid,
                                expected_ref,
                                actual_ref: item
                                    .lock
                                    .as_ref()
                                    .map_or_else(|| "none".to_string(), |l| l.lock_ref.to_string()),
                            }));
                        }
                        let rule = self
                            .engine
                            .load_template_rule_in_tx(&mut tx, realm_id, &item.template_id)
                            .await?;
                        validate_transfer_binding(
                            item,
                            &dest_side.account_id,
                            dest_side.character_id.as_ref(),
                            rule.as_ref(),
                        )?;
                        move_plan.push((
                            iid,
                            &dest_side.account_id,
                            dest_side.character_id.as_ref(),
                            &dest_side.receive_container,
                        ));
                    }

                    // Swap items in canonical instance_id ASC order into each recipient's receive_container.
                    move_plan.sort_by_key(|(iid, _, _, _)| *iid);
                    let move_sql = self.engine.sql(
                        "UPDATE {{S}}.item_instances \
                         SET account_id = $2, character_id = $3, container_id = $4, \
                             lock_kind = NULL, lock_ref = NULL, lock_expires_at = NULL, version = version + 1 \
                         WHERE instance_id = $1",
                    );
                    for (iid, dest_acc, dest_char, dest_container) in move_plan {
                        stmt::query(&move_sql)
                            .bind(iid.as_uuid())
                            .bind(dest_acc.as_str())
                            .bind(dest_char.map(CharacterId::as_str))
                            .bind(dest_container.as_str())
                            .execute(&mut *tx)
                            .await?;
                    }

                    // Resolve opaque GDPR subject IDs for both participants.
                    let init_subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, &trade.initiator.account_id, now)
                        .await?;
                    let other_subj = self
                        .engine
                        .ensure_subject_in_tx(
                            &mut tx,
                            realm_id,
                            &trade.counterparty.account_id,
                            now,
                        )
                        .await?;
                    let init_owner = init_subj.to_string();
                    let other_owner = other_subj.to_string();

                    // Capture GDPR-safe pre-swap item metadata & ownership moves for risk & rollback engines.
                    let mut item_moves = Vec::with_capacity(all_item_ids.len());
                    for (&iid, from_subj, to_subj) in trade
                        .initiator
                        .item_offers
                        .iter()
                        .map(|id| (id, init_subj, other_subj))
                        .chain(
                            trade
                                .counterparty
                                .item_offers
                                .iter()
                                .map(|id| (id, other_subj, init_subj)),
                        )
                    {
                        if let Some(item) = locked_items.get(&iid) {
                            let valuation_bucket = item
                                .metadata
                                .get("valuation_bucket")
                                .and_then(Value::as_str)
                                .unwrap_or("default")
                                .to_string();
                            let appraised_value = item
                                .metadata
                                .get("appraised_value")
                                .and_then(Value::as_i64);
                            item_moves.push(json!({
                                "instance_id": item.instance_id,
                                "template_id": &item.template_id,
                                "valuation_bucket": valuation_bucket,
                                "appraised_value": appraised_value,
                                "quantity": item.quantity,
                                "before_owner_subject_id": from_subj,
                                "after_owner_subject_id": to_subj,
                                "before_character_id": &item.character_id,
                                "before_container_id": &item.container_id,
                                "before_binding_policy": item.binding_policy,
                                "before_version": item.version,
                            }));
                        }
                    }

                    // Build multi-currency escrow settlements preserving EXACT (bucket, expires_at)
                    // for every escrowed leg, ensure all destination bucket rows exist, then lock
                    // & apply ALL currencies in ONE canonical ORDER BY account_key ASC pass!
                    let mut by_currency: BTreeMap<CurrencyId, Vec<CurrencyPosting>> =
                        BTreeMap::new();
                    let mut currency_transfers = Vec::new();
                    let times = trade.settlement_times(now);
                    for (from_side, to_side, from_subj, to_subj, to_owner) in [
                        (&trade.initiator, &trade.counterparty, init_subj, other_subj, &other_owner),
                        (&trade.counterparty, &trade.initiator, other_subj, init_subj, &init_owner),
                    ] {
                        for (cur, legs) in &from_side.escrow_legs {
                            let total: i64 = legs.iter().map(|l| l.amount).sum();
                            if total <= 0 {
                                continue;
                            }
                            let escrow_key = escrow_trade_account_key(realm_id, trade_id, cur);
                            let list = by_currency.entry(cur.clone()).or_default();
                            list.push(CurrencyPosting {
                                account_key: escrow_key,
                                delta: -total,
                            });
                            for leg in legs {
                                let dest_key = self
                                    .engine
                                    .ensure_proceeds_account_in_tx(
                                        &mut tx,
                                        realm_id,
                                        to_owner,
                                        to_side.character_id.as_ref(),
                                        cur,
                                        leg.bucket,
                                        leg.expires_at,
                                        &times,
                                    )
                                    .await?;
                                currency_transfers.push(json!({
                                    "currency_id": cur,
                                    "from_subject_id": from_subj,
                                    "to_subject_id": to_subj,
                                    "from_account_key": &leg.source_account_key,
                                    "to_account_key": &dest_key,
                                    "amount": leg.amount,
                                }));
                                list.push(CurrencyPosting {
                                    account_key: dest_key,
                                    delta: leg.amount,
                                });
                            }
                        }
                    }

                    let batches: Vec<(CurrencyId, Vec<CurrencyPosting>)> =
                        by_currency.into_iter().collect();
                    self.engine
                        .apply_multi_currency_postings_in_tx(&mut tx, realm_id, tx_id, &batches, now)
                        .await?;

                    let del_legs = self
                        .engine
                        .sql("DELETE FROM {{S}}.trade_currency_escrow_legs WHERE trade_id = $1");
                    stmt::query(&del_legs)
                        .bind(trade_id.as_uuid())
                        .execute(&mut *tx)
                        .await?;

                    let upd_trade = self
                        .engine
                        .sql("UPDATE {{S}}.trade_sessions SET status = 'committed' WHERE trade_id = $1");
                    stmt::query(&upd_trade)
                        .bind(trade_id.as_uuid())
                        .execute(&mut *tx)
                        .await?;

                    trade.status = TradeStatus::Committed;
                    trade.initiator.escrow_legs.clear();
                    trade.counterparty.escrow_legs.clear();

                    // Run studio sidecar hook inside the EXACT SAME SQL transaction.
                    hook_ref(&mut tx, &trade, &locked_items)
                        .await
                        .map_err(TxFailure::Domain)?;

                    let actor_subj = if &trade.initiator.account_id == actor_account {
                        init_subj
                    } else {
                        other_subj
                    };
                    let actor_str = actor_subj.to_string();
                    let mut refs = vec![
                        EntityRef::new(EntityType::Trade, trade_id.to_string()),
                        EntityRef::new(EntityType::Account, init_owner),
                        EntityRef::new(EntityType::Account, other_owner),
                    ];
                    for iid in all_item_ids {
                        refs.push(EntityRef::new(EntityType::Item, iid.to_string()));
                    }

                    let mut after_snapshot = trade_event_snapshot(&trade, init_subj, other_subj);
                    if let Some(obj) = after_snapshot.as_object_mut() {
                        obj.insert("item_moves".to_string(), json!(item_moves));
                        obj.insert("currency_transfers".to_string(), json!(currency_transfers));
                    }

                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(&actor_str),
                            None,
                            EventSource::PlayerRpc,
                            EventType::TradeCommitted,
                            None,
                            Some(json!({ "status": "open", "revision": trade.revision })),
                            Some(after_snapshot),
                            &refs,
                            now,
                        )
                        .await?;

                    Ok((tx, trade))
                },
            )
            .await
    }

    /// Cancels an open trade, unlocking all items and refunding every escrowed currency leg
    /// back to its exact originating bucket.
    pub async fn cancel_trade(
        &self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        trade_id: TradeId,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        let payload = json!({
            "realm_id": realm_id, "actor": actor_account, "trade_id": trade_id
        });
        self.engine
            .run_idempotent_player_op(
                "cancel_trade",
                realm_id,
                idempotency_key,
                &payload,
                actor_account,
                Some(EntityType::Trade),
                Some(trade_id.to_string()),
                |mut tx, _now, tx_id, corr| async move {
                    let trade = self
                        .engine
                        .lock_trade_in_tx(&mut tx, realm_id, trade_id)
                        .await?;
                    let now = self.engine.refresh_now(&mut tx).await?;
                    trade.side_index(actor_account)?;
                    if trade.status != TradeStatus::Open {
                        return Err(TxFailure::Domain(EconomyError::InvalidTradeState {
                            trade_id,
                            state: trade.status,
                            action: "cancel_trade".to_string(),
                        }));
                    }

                    let actor_subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, actor_account, now)
                        .await?;
                    let actor_str = actor_subj.to_string();
                    let updated = self
                        .engine
                        .release_trade_in_tx(
                            &mut tx,
                            &trade,
                            TradeStatus::Cancelled,
                            EventType::TradeCancelled,
                            EventSource::PlayerRpc,
                            Some(&actor_str),
                            tx_id,
                            corr,
                            Some(idempotency_key),
                            now,
                        )
                        .await?;
                    Ok((tx, updated))
                },
            )
            .await
    }

    /// Fails if `(account_id, character_id)` cannot take part in one more open trade.
    ///
    /// Everyone who would occupy a slot of the same participant takes the same advisory lock
    /// until they commit, so two of them cannot both count before either is visible. It is taken
    /// after trade and item rows and before currency accounts.
    async fn claim_trade_slot_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        account_id: &AccountId,
        character_id: Option<&CharacterId>,
        now: DateTime<Utc>,
    ) -> TxResult<()> {
        let purpose = json!(["open_trade_cap", realm_id, account_id, character_id]).to_string();
        stmt::query("SELECT pg_advisory_xact_lock($1)")
            .bind(advisory_lock_key(&self.engine.config.schema, &purpose))
            .execute(&mut **tx)
            .await?;
        let open: i64 = stmt::query_scalar(&self.engine.sql(
            "SELECT COUNT(*)::BIGINT FROM {{S}}.trade_sessions \
             WHERE realm_id = $1 AND status = 'open' AND expires_at > $2 \
               AND ((initiator_account_id = $3 AND initiator_character_id IS NOT DISTINCT FROM $4) \
                 OR (counterparty_account_id = $3 AND counterparty_character_id IS NOT DISTINCT FROM $4 \
                     AND counterparty_engaged))",
        ))
        .bind(realm_id.as_str())
        .bind(now)
        .bind(account_id.as_str())
        .bind(character_id.map(CharacterId::as_str))
        .fetch_one(&mut **tx)
        .await?;
        let limit = self.engine.config.max_open_trades_per_character;
        if open >= limit {
            return Err(TxFailure::Domain(EconomyError::CapExceeded {
                cap: "max_open_trades".to_string(),
                limit,
                current: open.saturating_add(1),
            }));
        }
        Ok(())
    }

    /// Claims a trade slot if `actor`'s next action is the one that engages them in `trade`.
    async fn ensure_may_engage_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        trade: &TradeSession,
        actor: &AccountId,
        now: DateTime<Utc>,
    ) -> TxResult<()> {
        let Some(side) = trade.side_to_engage(actor)? else {
            return Ok(());
        };
        self.claim_trade_slot_in_tx(
            tx,
            &trade.realm_id,
            &side.account_id,
            side.character_id.as_ref(),
            now,
        )
        .await
    }
}
