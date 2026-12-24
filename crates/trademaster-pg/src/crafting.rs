//! PostgreSQL atomic crafting execution: multi-stack input consumption, catalyst verification,
//! striped currency fee sinks, deterministic RNG safety, Rust pre-commit hooks, and FFI Prepare/Commit.

use crate::internal::{TxFailure, decode_currency_row};
use crate::player::PlayerOps;
use crate::stmt;
use rand::Rng;
use sqlx::PgConnection;
use std::collections::{BTreeMap, BTreeSet};
use trademaster_domain::{
    CraftConsumedItem, CraftEventSnapshot, CraftFeePostings, CraftRequest, CraftResult,
    CurrencyAccount, CurrencyBucket, CurrencyId, CurrencyPosting, EconomyError, EntityRef,
    EntityType, EventSource, EventType, IdempotencyKey, InstanceId, ItemInstance, ItemSnapshot,
    PreparedCraftToken, Result, checked_add_i64, plan_multi_stack_consumption, plan_spend_split,
    system_sink_stripe, validate_new_or_growing_stack,
};

impl PlayerOps<'_> {
    /// Atomically executes a craft recipe in PostgreSQL with zero-race idempotency.
    ///
    /// Lock order: `idempotency_keys` -> `item_instances (ASC)` -> `currency_accounts (ASC)`.
    pub async fn craft(
        &self,
        request: &CraftRequest,
        idempotency_key: &IdempotencyKey,
    ) -> Result<CraftResult> {
        self.craft_with_hook_inner(request, None, idempotency_key, async |_, _, _| Ok(()))
            .await
    }

    /// Atomically executes a craft recipe while running a custom native Rust async validation
    /// hook INSIDE the locked PostgreSQL transaction (zero TOCTOU against studio sidecar tables).
    ///
    /// If `hook` returns `Err(e)`, the entire transaction rolls back cleanly.
    ///
    /// The hook can run more than once: when PostgreSQL reports a deadlock or serialization
    /// failure, the transaction rolls back and is repeated from the start. Everything written
    /// through the given connection rolls back too, so keep the effects there; anything else
    /// (network calls, files, in-memory state) must tolerate being repeated or undone.
    pub async fn craft_with_hook<F>(
        &self,
        request: &CraftRequest,
        idempotency_key: &IdempotencyKey,
        hook: F,
    ) -> Result<CraftResult>
    where
        F: AsyncFn(
            &mut PgConnection,
            &CraftRequest,
            &BTreeMap<InstanceId, ItemInstance>,
        ) -> Result<()>,
    {
        self.engine.prepare_partitions_for_hook().await;
        self.craft_with_hook_inner(request, None, idempotency_key, hook)
            .await
    }

    async fn craft_with_hook_inner<F>(
        &self,
        request: &CraftRequest,
        prepared_token: Option<&PreparedCraftToken>,
        idempotency_key: &IdempotencyKey,
        hook: F,
    ) -> Result<CraftResult>
    where
        F: AsyncFn(
            &mut PgConnection,
            &CraftRequest,
            &BTreeMap<InstanceId, ItemInstance>,
        ) -> Result<()>,
    {
        request.validate()?;
        let payload = serde_json::to_value(request).map_err(|e| EconomyError::Internal {
            message: format!("failed to encode craft request: {e}"),
        })?;
        let hook_ref = &hook;

        self.engine
            .run_idempotent_player_op(
                "craft",
                &request.realm_id,
                idempotency_key,
                &payload,
                &request.account_id,
                Some(EntityType::Account),
                Some(request.account_id.to_string()),
                |mut tx, now, tx_id, corr| async move {
                    if let Some(tok) = prepared_token {
                        tok.ensure_valid_at(now)?;
                        self.engine
                            .spend_token_in_tx(&mut tx, tok.token_id, tok.expires_at)
                            .await?;
                    }
                    // Validate uniqueness across input stacks and catalysts.
                    let mut all_item_ids: Vec<InstanceId> = Vec::new();
                    let mut seen_inputs = BTreeSet::new();
                    let mut templates_to_check = Vec::new();

                    for inp in &request.inputs {
                        templates_to_check.push(&inp.template_id);
                        for &iid in &inp.instance_ids {
                            if !seen_inputs.insert(iid) {
                                return Err(TxFailure::Domain(EconomyError::InvalidInput {
                                    field: "instance_ids".to_string(),
                                    reason: format!("duplicate input instance_id `{iid}`"),
                                }));
                            }
                            all_item_ids.push(iid);
                        }
                    }
                    for cat in &request.catalysts {
                        templates_to_check.push(&cat.required_template_id);
                        if seen_inputs.contains(&cat.instance_id) {
                            return Err(TxFailure::Domain(EconomyError::InvalidInput {
                                field: "catalysts".to_string(),
                                reason: format!(
                                    "catalyst `{}` cannot also be consumed as an input",
                                    cat.instance_id
                                ),
                            }));
                        }
                        all_item_ids.push(cat.instance_id);
                    }
                    for out in &request.outputs {
                        templates_to_check.push(&out.template_id);
                    }

                    self.engine
                        .check_breakers_in_tx(
                            &mut tx,
                            &request.realm_id,
                            false,
                            &[&request.account_id],
                            &templates_to_check,
                        )
                        .await?;

                    // 1. Lock ALL input & catalyst item instances in strict ascending `instance_id` order.
                    let locked_items = self
                        .engine
                        .lock_items_ordered_in_tx(&mut tx, &request.realm_id, &all_item_ids)
                        .await?;

                    for (&iid, &expected) in
                        prepared_token.into_iter().flat_map(|t| &t.item_versions)
                    {
                        let item = locked_items.get(&iid).ok_or_else(|| EconomyError::NotFound {
                            entity_type: "item".to_string(),
                            entity_id: iid.to_string(),
                        })?;
                        if item.version != expected {
                            return Err(TxFailure::Domain(EconomyError::StaleVersion {
                                entity_id: iid.to_string(),
                                expected,
                                actual: item.version,
                            }));
                        }
                    }

                    for cat in &request.catalysts {
                        let item = locked_items.get(&cat.instance_id).ok_or_else(|| {
                            EconomyError::NotFound {
                                entity_type: "item".to_string(),
                                entity_id: cat.instance_id.to_string(),
                            }
                        })?;
                        if item.account_id != request.account_id {
                            return Err(TxFailure::Domain(EconomyError::UnauthorizedOwner {
                                entity_id: item.instance_id.to_string(),
                                expected_account: item.account_id.to_string(),
                                actual_account: request.account_id.to_string(),
                            }));
                        }
                        if item.template_id != cat.required_template_id {
                            return Err(TxFailure::Domain(EconomyError::InvalidInput {
                                field: "catalysts".to_string(),
                                reason: format!(
                                    "catalyst `{}` has template `{}`, expected `{}`",
                                    item.instance_id, item.template_id, cat.required_template_id
                                ),
                            }));
                        }
                        item.ensure_unlocked(now)?;
                    }

                    let mut consumption_plans = Vec::new();
                    for inp in &request.inputs {
                        let mut stacks = Vec::with_capacity(inp.instance_ids.len());
                        for &iid in &inp.instance_ids {
                            let item = locked_items.get(&iid).ok_or_else(|| {
                                EconomyError::NotFound {
                                    entity_type: "item".to_string(),
                                    entity_id: iid.to_string(),
                                }
                            })?;
                            stacks.push(item);
                        }
                        let plans = plan_multi_stack_consumption(
                            &stacks,
                            &request.account_id,
                            request.character_id.as_ref(),
                            &inp.template_id,
                            inp.total_quantity,
                            now,
                        )?;
                        consumption_plans.extend(plans);
                    }

                    // Validate outputs against live-patch template rules.
                    let mut resolved_outputs = Vec::with_capacity(request.outputs.len());
                    for out in &request.outputs {
                        let rule = self
                            .engine
                            .load_template_rule_in_tx(&mut tx, &request.realm_id, &out.template_id)
                            .await?;
                        validate_new_or_growing_stack(rule.as_ref(), out.quantity, false)?;
                        let binding = match &rule {
                            Some(r) => out.binding_policy.stricter(r.binding_policy),
                            None => out.binding_policy,
                        };
                        resolved_outputs.push((out, binding));
                    }

                    // 2. Lock ALL currency accounts across all fees in ONE single ascending lock pass.
                    let subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, &request.realm_id, &request.account_id, now)
                        .await?;
                    let owner_str = subj.to_string();

                    let mut fee_currencies: BTreeSet<CurrencyId> = BTreeSet::new();
                    let mut sink_keys_by_fee: Vec<String> =
                        Vec::with_capacity(request.currency_fees.len());
                    for fee in &request.currency_fees {
                        fee_currencies.insert(fee.currency_id.clone());
                        let seed: u64 = rand::rng().random();
                        let sink_key = system_sink_stripe(
                            &request.realm_id,
                            "craft_fee",
                            &fee.currency_id,
                            seed,
                        );
                        self.engine
                            .ensure_currency_account_in_tx(
                                &mut tx,
                                &sink_key,
                                &request.realm_id,
                                "system",
                                None,
                                &fee.currency_id,
                                CurrencyBucket::Free,
                                None,
                                true,
                            )
                            .await?;
                        sink_keys_by_fee.push(sink_key);
                    }

                    let mut all_postings = Vec::new();
                    let mut fee_postings = Vec::with_capacity(request.currency_fees.len());
                    if !request.currency_fees.is_empty() {
                        let cur_list: Vec<&str> =
                            fee_currencies.iter().map(CurrencyId::as_str).collect();
                        let mut keys_to_lock: BTreeSet<String> =
                            sink_keys_by_fee.iter().cloned().collect();
                        let find_sql = self.engine.sql(
                            "SELECT account_key FROM {{S}}.currency_accounts \
                             WHERE realm_id = $1 AND account_id = $2 \
                               AND character_id IS NOT DISTINCT FROM $3 \
                               AND currency_id = ANY($4)",
                        );
                        for row in stmt::query(&find_sql)
                            .bind(request.realm_id.as_str())
                            .bind(&owner_str)
                            .bind(request.character_id.as_ref().map(trademaster_domain::CharacterId::as_str))
                            .bind(&cur_list)
                            .fetch_all(&mut *tx)
                            .await?
                        {
                            keys_to_lock.insert(sqlx::Row::try_get(&row, "account_key")?);
                        }
                        let sorted_keys: Vec<String> = keys_to_lock.into_iter().collect();
                        let lock_sql = self.engine.sql(
                            "SELECT account_key, realm_id, account_id, character_id, currency_id, bucket, \
                                    expires_at, balance, allow_negative, version \
                             FROM {{S}}.currency_accounts \
                             WHERE account_key = ANY($1) \
                             ORDER BY account_key ASC \
                             FOR UPDATE",
                        );
                        let mut locked_accts: BTreeMap<String, CurrencyAccount> = BTreeMap::new();
                        for row in stmt::query(&lock_sql)
                            .bind(&sorted_keys)
                            .fetch_all(&mut *tx)
                            .await?
                        {
                            let acc = decode_currency_row(&row)?;
                            locked_accts.insert(acc.account_key.clone(), acc);
                        }

                        // Plan fee splits against locked balances.
                        let mut simulated_debits: BTreeMap<String, i64> = BTreeMap::new();
                        let mut batches: Vec<(CurrencyId, Vec<CurrencyPosting>)> = Vec::new();
                        for (fee, sink_key) in request.currency_fees.iter().zip(sink_keys_by_fee) {
                            let eligible: Vec<CurrencyAccount> = locked_accts
                                .values()
                                .filter(|a| {
                                    a.account_id.as_str() == owner_str
                                        && a.character_id == request.character_id
                                        && a.currency_id == fee.currency_id
                                })
                                .map(|a| {
                                    let mut c = a.clone();
                                    if let Some(&d) = simulated_debits.get(&c.account_key) {
                                        c.balance = c.balance.saturating_sub(d);
                                    }
                                    c
                                })
                                .collect();
                            let legs = plan_spend_split(
                                &eligible,
                                &request.account_id,
                                &fee.currency_id,
                                fee.amount,
                                fee.priority,
                                now,
                            )?;
                            let mut postings = Vec::with_capacity(legs.len() + 1);
                            for leg in legs {
                                let entry = simulated_debits
                                    .entry(leg.source_account_key.clone())
                                    .or_insert(0);
                                *entry = checked_add_i64(*entry, leg.amount, "pg_craft_fee_sim")?;
                                postings.push(CurrencyPosting {
                                    account_key: leg.source_account_key,
                                    delta: -leg.amount,
                                });
                            }
                            postings.push(CurrencyPosting {
                                account_key: sink_key,
                                delta: fee.amount,
                            });
                            all_postings.extend(postings.iter().cloned());
                            fee_postings.push(CraftFeePostings {
                                currency_id: fee.currency_id.clone(),
                                postings: postings.clone(),
                            });
                            batches.push((fee.currency_id.clone(), postings));
                        }

                        // Execute native Rust pre-commit validation hook while ALL rows are locked!
                        hook_ref(&mut tx, request, &locked_items)
                            .await
                            .map_err(TxFailure::Domain)?;

                        self.engine
                            .apply_postings_on_locked_in_tx(
                                &mut tx,
                                &request.realm_id,
                                tx_id,
                                &batches,
                                &locked_accts,
                                now,
                            )
                            .await?;
                    } else {
                        // Execute native Rust pre-commit validation hook while ALL items are locked!
                        hook_ref(&mut tx, request, &locked_items)
                            .await
                            .map_err(TxFailure::Domain)?;
                    }

                    // 3. Apply input stack consumptions (delete or decrement).
                    let del_sql = self
                        .engine
                        .sql("DELETE FROM {{S}}.item_instances WHERE instance_id = $1");
                    let upd_sql = self.engine.sql(
                        "UPDATE {{S}}.item_instances \
                         SET quantity = $2, lock_kind = NULL, lock_ref = NULL, lock_expires_at = NULL, version = version + 1 \
                         WHERE instance_id = $1",
                    );
                    let mut entity_refs = vec![EntityRef::new(EntityType::Account, owner_str.clone())];
                    let mut consumed_items = Vec::with_capacity(consumption_plans.len());
                    for plan in &consumption_plans {
                        entity_refs
                            .push(EntityRef::new(EntityType::Item, plan.instance_id.to_string()));
                        if let Some(orig) = locked_items.get(&plan.instance_id) {
                            self.engine
                                .emit_lazy_unlock_if_expired_in_tx(
                                    &mut tx, orig, subj, tx_id, corr, now,
                                )
                                .await?;
                            consumed_items.push(CraftConsumedItem {
                                item: ItemSnapshot::new(orig, subj),
                                consumed_quantity: plan.consume_qty,
                                remaining_quantity: plan.remaining_qty,
                            });
                        }
                        if plan.remaining_qty == 0 {
                            stmt::query(&del_sql)
                                .bind(plan.instance_id.as_uuid())
                                .execute(&mut *tx)
                                .await?;
                        } else {
                            stmt::query(&upd_sql)
                                .bind(plan.instance_id.as_uuid())
                                .bind(plan.remaining_qty)
                                .execute(&mut *tx)
                                .await?;
                        }
                    }

                    // 4. Mint crafted output items atomically.
                    let ins_sql = self.engine.sql(
                        "INSERT INTO {{S}}.item_instances \
                         (instance_id, realm_id, template_id, account_id, character_id, container_id, \
                          quantity, binding_policy, lock_kind, lock_ref, lock_expires_at, version, metadata) \
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULL, NULL, NULL, 1, $9)",
                    );
                    let mut minted_outputs = Vec::with_capacity(resolved_outputs.len());
                    for (out, binding) in resolved_outputs {
                        let iid = InstanceId::new_v7(now);
                        stmt::query(&ins_sql)
                            .bind(iid.as_uuid())
                            .bind(request.realm_id.as_str())
                            .bind(out.template_id.as_str())
                            .bind(request.account_id.as_str())
                            .bind(request.character_id.as_ref().map(trademaster_domain::CharacterId::as_str))
                            .bind(out.container_id.as_str())
                            .bind(out.quantity)
                            .bind(binding.as_str())
                            .bind(&out.metadata)
                            .execute(&mut *tx)
                            .await?;
                        let item = ItemInstance {
                            instance_id: iid,
                            realm_id: request.realm_id.clone(),
                            template_id: out.template_id.clone(),
                            account_id: request.account_id.clone(),
                            character_id: request.character_id.clone(),
                            container_id: out.container_id.clone(),
                            quantity: out.quantity,
                            binding_policy: binding,
                            lock: None,
                            version: 1,
                            metadata: out.metadata.clone(),
                        };
                        entity_refs.push(EntityRef::new(EntityType::Item, iid.to_string()));
                        minted_outputs.push(item);
                    }

                    let snapshot = CraftEventSnapshot {
                        recipe_id: request.recipe_id.clone(),
                        rng_seed: request.rng_seed.clone(),
                        consumed: consumption_plans.clone(),
                        minted_outputs: minted_outputs
                            .iter()
                            .map(|item| ItemSnapshot::new(item, subj))
                            .collect(),
                        currency_postings: all_postings.clone(),
                        consumed_items: Some(consumed_items),
                        currency_fees: Some(fee_postings),
                    };
                    let state_after =
                        serde_json::to_value(&snapshot).map_err(|e| EconomyError::Internal {
                            message: format!("failed to encode craft event: {e}"),
                        })?;
                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            &request.realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(&owner_str),
                            request.character_id.as_ref(),
                            EventSource::PlayerRpc,
                            EventType::ItemCrafted,
                            Some(&request.recipe_id),
                            None,
                            Some(state_after),
                            &entity_refs,
                            now,
                        )
                        .await?;

                    Ok((
                        tx,
                        CraftResult {
                            tx_id,
                            recipe_id: request.recipe_id.clone(),
                            rng_seed: request.rng_seed.clone(),
                            consumed: consumption_plans,
                            minted_outputs,
                            currency_postings: all_postings,
                        },
                    ))
                },
            )
            .await
    }

    /// Lock-free Prepare step for Python/JS pre-commit crafting validation (zero DB locks held across FFI).
    pub async fn prepare_craft(&self, request: CraftRequest) -> Result<PreparedCraftToken> {
        request.validate()?;
        let now = self.engine.current_now().await?;
        let mut versions = BTreeMap::new();
        for inp in &request.inputs {
            for &iid in &inp.instance_ids {
                let item = self
                    .get_item(&request.realm_id, iid)
                    .await?
                    .ok_or_else(|| EconomyError::NotFound {
                        entity_type: "item".to_string(),
                        entity_id: iid.to_string(),
                    })?;
                item.ensure_unlocked(now)?;
                versions.insert(iid, item.version);
            }
        }
        for cat in &request.catalysts {
            let item = self
                .get_item(&request.realm_id, cat.instance_id)
                .await?
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "item".to_string(),
                    entity_id: cat.instance_id.to_string(),
                })?;
            item.ensure_unlocked(now)?;
            versions.insert(cat.instance_id, item.version);
        }
        self.engine
            .sign_token(PreparedCraftToken {
                token_id: trademaster_domain::PreparedTokenId::new_v7(now),
                request,
                item_versions: versions,
                issued_at: now,
                expires_at: now + self.engine.config.prepared_token_ttl,
                signature: String::new(),
            })
            .await
    }

    /// Atomically re-verifies token TTL and every item version captured in `token` inside the
    /// locked DB transaction before executing the craft (eliminating TOCTOU across Python/JS FFI).
    pub async fn commit_prepared_craft(
        &self,
        token: &PreparedCraftToken,
        idempotency_key: &IdempotencyKey,
    ) -> Result<CraftResult> {
        self.engine.verify_token(token).await?;
        self.craft_with_hook_inner(
            &token.request,
            Some(token),
            idempotency_key,
            async |_, _, _| Ok(()),
        )
        .await
    }
}
