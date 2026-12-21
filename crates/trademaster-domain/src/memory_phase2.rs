//! Phase 2 (`v0.5`) extensions for [`MemoryEngine`]: atomic crafting, escrow-backed
//! auction house (soft close, deposits, tax sinks, delayed payout holds, CQRS search),
//! 3-mode LiveOps rollbacks, and IAP chargeback clawbacks.

use super::{
    CurrencyTransferResult, MemoryAdminOps, MemoryDebugOps, MemoryEngine, MemoryPlayerOps,
    MemorySweeperOps,
};
use crate::auction::{
    AuctionBidResult, AuctionListing, AuctionSearchFilter, AuctionSearchRow,
    AuctionSettlementResult, AuctionStatus, PayoutStatus, PostAuctionRequest,
};
use crate::crafting::{CraftRequest, CraftResult, plan_multi_stack_consumption};
use crate::error::{EconomyError, Result};
use crate::events::{
    CursorPage, EntityRef, EntityType, EventSource, EventType, TimelineEntry,
    auction_event_snapshot, item_event_snapshot,
};
use crate::ids::{
    AccountId, CharacterId, ContainerId, CorrelationId, CurrencyId, IdempotencyKey, InstanceId,
    ListingId, LockRef, ProviderTxId, RealmId, SubjectId, TxId,
};
use crate::liveops::{
    ChargebackResult, IapGrantRecord, RollbackCurrencyDelta, RollbackItemAssessment,
    RollbackItemStatus, RollbackMode, RollbackReport,
};
use crate::prepare::{PreparedAuctionBuyoutToken, PreparedCraftToken, canonical_request_hash};
use crate::trade::EscrowCurrencyLeg;
use crate::types::{
    AdminContext, CurrencyAccount, CurrencyBucket, CurrencyPosting, ItemInstance, ItemLock,
    LockKind, SpendPriority, apply_merge_patch, checked_add_i64, escrow_auction_bid_account_key,
    escrow_auction_deposit_account_key, escrow_auction_payout_account_key, plan_spend_split,
    player_currency_account_key, system_sink_stripe, validate_new_or_growing_stack,
    validate_transfer_binding,
};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

fn json_contains(haystack: &Value, needle: &Value) -> bool {
    match (haystack, needle) {
        (Value::Object(h), Value::Object(n)) => n
            .iter()
            .all(|(k, nv)| h.get(k).is_some_and(|hv| json_contains(hv, nv))),
        (Value::Array(h), Value::Array(n)) => {
            n.iter().all(|nv| h.iter().any(|hv| json_contains(hv, nv)))
        }
        (a, b) => a == b,
    }
}

fn split_legs_proportionally(
    legs: &[EscrowCurrencyLeg],
    take_amount: i64,
) -> (Vec<EscrowCurrencyLeg>, Vec<EscrowCurrencyLeg>) {
    let mut remaining = take_amount;
    let mut taken = Vec::new();
    let mut kept = Vec::new();
    for leg in legs {
        if remaining <= 0 {
            kept.push(leg.clone());
            continue;
        }
        let take = leg.amount.min(remaining);
        if take > 0 {
            taken.push(EscrowCurrencyLeg {
                source_account_key: leg.source_account_key.clone(),
                bucket: leg.bucket,
                expires_at: leg.expires_at,
                amount: take,
            });
            remaining -= take;
        }
        let left = leg.amount - take;
        if left > 0 {
            kept.push(EscrowCurrencyLeg {
                source_account_key: leg.source_account_key.clone(),
                bucket: leg.bucket,
                expires_at: leg.expires_at,
                amount: left,
            });
        }
    }
    (taken, kept)
}

impl MemoryEngine {
    fn count_active_listings(&self, realm_id: &RealmId, seller_account: &AccountId) -> i64 {
        let cnt = self
            .auctions
            .values()
            .filter(|l| {
                &l.realm_id == realm_id
                    && &l.seller_account_id == seller_account
                    && l.status == AuctionStatus::Active
            })
            .count();
        i64::try_from(cnt).unwrap_or(i64::MAX)
    }

    #[allow(clippy::too_many_arguments)]
    fn settle_sold_auction(
        &mut self,
        listing_id: ListingId,
        buyer_account: &AccountId,
        buyer_character: Option<CharacterId>,
        buyer_receive_container: ContainerId,
        sale_price: i64,
        payment_legs: Vec<EscrowCurrencyLeg>,
        payment_source_key: String,
        event_type: EventType,
        source: EventSource,
        idempotency_key: Option<&IdempotencyKey>,
        payout_hold_until: Option<DateTime<Utc>>,
        tx_id: TxId,
        corr: CorrelationId,
        now: DateTime<Utc>,
    ) -> Result<AuctionSettlementResult> {
        let mut listing =
            self.auctions
                .get(&listing_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "listing".to_string(),
                    entity_id: listing_id.to_string(),
                })?;
        let item = self
            .items
            .get(&listing.instance_id)
            .cloned()
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "item".to_string(),
                entity_id: listing.instance_id.to_string(),
            })?;

        let seller_subj = self.ensure_subject(&listing.realm_id, &listing.seller_account_id, now);
        let buyer_subj = self.ensure_subject(&listing.realm_id, buyer_account, now);
        let seller_owner_str = seller_subj.to_string();
        let seller_owner_id = AccountId::new(seller_owner_str.clone())?;
        let system_owner = AccountId::new("system")?;
        let escrow_owner = AccountId::new("escrow")?;

        let (seller_net, tax_burned) = listing.compute_sale_split(sale_price)?;
        let (seller_legs, _tax_legs) = split_legs_proportionally(&payment_legs, seller_net);

        let mut postings = Vec::new();
        // Debit payment source (either auction bid escrow or buyer directly via escrow legs).
        if payment_source_key.starts_with("escrow:") {
            postings.push(CurrencyPosting {
                account_key: payment_source_key,
                delta: -sale_price,
            });
        } else {
            for leg in &payment_legs {
                postings.push(CurrencyPosting {
                    account_key: leg.source_account_key.clone(),
                    delta: -leg.amount,
                });
            }
        }

        // Burn marketplace tax to striped sink.
        let tax_sink_key = if tax_burned > 0 {
            let tax_key = system_sink_stripe(
                &listing.realm_id,
                "marketplace_tax",
                &listing.currency_id,
                self.next_seq(),
            );
            self.ensure_currency_account(
                tax_key.clone(),
                &listing.realm_id,
                &system_owner,
                None,
                &listing.currency_id,
                CurrencyBucket::Free,
                None,
                true,
            );
            postings.push(CurrencyPosting {
                account_key: tax_key.clone(),
                delta: tax_burned,
            });
            Some(tax_key)
        } else {
            None
        };

        // Precompute exact seller payout destination account keys for both immediate & delayed settlement rollback.
        let mut seller_payout_legs = Vec::new();
        for leg in &seller_legs {
            let seller_key = player_currency_account_key(
                &listing.realm_id,
                &seller_owner_str,
                listing.seller_character_id.as_ref(),
                &listing.currency_id,
                leg.bucket,
                leg.expires_at,
            );
            seller_payout_legs.push(json!({
                "account_key": seller_key,
                "amount": leg.amount,
            }));
        }
        let buyer_payment_legs: Vec<Value> = payment_legs
            .iter()
            .map(|leg| {
                json!({
                    "account_key": &leg.source_account_key,
                    "amount": leg.amount,
                })
            })
            .collect();

        // Credit seller net payout immediately or place into delayed payout hold escrow.
        let payout_held = payout_hold_until.is_some_and(|h| h > now) && seller_net > 0;
        let payout_escrow_key = if seller_net > 0 {
            if payout_held {
                let payout_key = escrow_auction_payout_account_key(
                    &listing.realm_id,
                    listing.listing_id,
                    &listing.currency_id,
                );
                self.ensure_currency_account(
                    payout_key.clone(),
                    &listing.realm_id,
                    &escrow_owner,
                    None,
                    &listing.currency_id,
                    CurrencyBucket::Free,
                    None,
                    false,
                );
                postings.push(CurrencyPosting {
                    account_key: payout_key.clone(),
                    delta: seller_net,
                });
                listing.payout_status = PayoutStatus::Held;
                listing.payout_hold_until = payout_hold_until;
                listing.payout_amount = seller_net;
                listing.payout_escrow_legs = seller_legs;
                Some(payout_key)
            } else {
                for leg in &seller_legs {
                    let seller_key = player_currency_account_key(
                        &listing.realm_id,
                        &seller_owner_str,
                        listing.seller_character_id.as_ref(),
                        &listing.currency_id,
                        leg.bucket,
                        leg.expires_at,
                    );
                    self.ensure_currency_account(
                        seller_key.clone(),
                        &listing.realm_id,
                        &seller_owner_id,
                        listing.seller_character_id.clone(),
                        &listing.currency_id,
                        leg.bucket,
                        leg.expires_at,
                        false,
                    );
                    postings.push(CurrencyPosting {
                        account_key: seller_key,
                        delta: leg.amount,
                    });
                }
                listing.payout_status = PayoutStatus::Settled;
                listing.payout_hold_until = None;
                listing.payout_amount = seller_net;
                listing.payout_escrow_legs.clear();
                None
            }
        } else {
            listing.payout_status = PayoutStatus::Settled;
            listing.payout_amount = 0;
            None
        };

        // Refund listing deposit to seller on successful sale.
        let deposit_refunded = listing.listing_deposit;
        if deposit_refunded > 0 {
            let dep_key = escrow_auction_deposit_account_key(
                &listing.realm_id,
                listing.listing_id,
                &listing.currency_id,
            );
            postings.push(CurrencyPosting {
                account_key: dep_key,
                delta: -deposit_refunded,
            });
            for leg in &listing.deposit_escrow_legs {
                postings.push(CurrencyPosting {
                    account_key: leg.source_account_key.clone(),
                    delta: leg.amount,
                });
            }
            listing.deposit_escrow_legs.clear();
        }

        self.apply_postings(&listing.realm_id, &listing.currency_id, &postings)?;

        // Capture pre-sale ownership/container metadata before delivering item to buyer.
        let appraised_value = item.metadata.get("appraised_value").and_then(Value::as_i64);
        let item_moves = vec![json!({
            "instance_id": item.instance_id,
            "template_id": &item.template_id,
            "valuation_bucket": &listing.valuation_bucket,
            "appraised_value": appraised_value,
            "quantity": item.quantity,
            "before_owner_subject_id": seller_subj,
            "after_owner_subject_id": buyer_subj,
            "before_character_id": &item.character_id,
            "before_container_id": &item.container_id,
        })];

        // Transfer item ownership and unlock.
        let mut delivered = item;
        delivered.account_id = buyer_account.clone();
        delivered.character_id = buyer_character.clone();
        delivered.container_id = buyer_receive_container;
        delivered.lock = None;
        delivered.version += 1;
        self.items.insert(delivered.instance_id, delivered.clone());

        listing.highest_bidder_account_id = Some(buyer_account.clone());
        listing.highest_bidder_character_id = buyer_character;
        listing.highest_bid = Some(sale_price);
        listing.bid_escrow_legs.clear();
        listing.status = AuctionStatus::Sold;
        listing.closed_at = Some(now);
        listing.version += 1;
        self.auctions.insert(listing.listing_id, listing.clone());

        let sale_event = self.record_event(
            &listing.realm_id,
            tx_id,
            corr,
            None,
            idempotency_key,
            Some(buyer_subj.to_string()),
            delivered.character_id.clone(),
            source,
            event_type,
            None,
            None,
            Some(json!({
                "listing": auction_event_snapshot(&listing, seller_subj, Some(buyer_subj)),
                "sale_price": sale_price,
                "currency_id": &listing.currency_id,
                "appraised_value": appraised_value,
                "seller_net_payout": seller_net,
                "tax_burned": tax_burned,
                "tax_sink_key": tax_sink_key,
                "payout_escrow_key": payout_escrow_key,
                "buyer_payment_legs": buyer_payment_legs,
                "seller_payout_legs": seller_payout_legs,
                "deposit_refunded": deposit_refunded,
                "payout_held": payout_held,
                "delivered_item": item_event_snapshot(&delivered, buyer_subj),
                "item_moves": item_moves,
            })),
            vec![
                EntityRef::new(EntityType::Listing, listing.listing_id.to_string()),
                EntityRef::new(EntityType::Item, delivered.instance_id.to_string()),
                EntityRef::new(EntityType::Account, seller_owner_str.clone()),
                EntityRef::new(EntityType::Account, buyer_subj.to_string()),
            ],
            now,
        );

        if payout_held {
            self.record_event(
                &listing.realm_id,
                tx_id,
                corr,
                Some(sale_event),
                idempotency_key,
                Some(seller_owner_str.clone()),
                listing.seller_character_id.clone(),
                source,
                EventType::AuctionPayoutHeld,
                None,
                None,
                Some(json!({
                    "listing_id": listing.listing_id,
                    "seller_subject_id": seller_subj,
                    "payout_amount": seller_net,
                    "payout_hold_until": payout_hold_until,
                })),
                vec![
                    EntityRef::new(EntityType::Listing, listing.listing_id.to_string()),
                    EntityRef::new(EntityType::Account, seller_owner_str),
                ],
                now,
            );
        }

        Ok(AuctionSettlementResult {
            listing,
            delivered_item: delivered,
            seller_net_payout: seller_net,
            tax_burned,
            deposit_refunded,
            payout_held,
        })
    }
}

impl MemoryPlayerOps<'_> {
    /// Atomically executes a craft recipe: consumes multi-stack inputs, validates catalysts,
    /// burns currency fees to striped sinks, and mints outputs under one `tx_id`.
    pub fn craft(
        &mut self,
        request: &CraftRequest,
        idempotency_key: &IdempotencyKey,
    ) -> Result<CraftResult> {
        request.validate()?;
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash("craft", request)?;
        if let Some(cached) = self.engine.check_idempotency::<CraftResult>(
            &request.realm_id,
            idempotency_key,
            &req_hash,
        )? {
            return Ok(cached);
        }

        let res = (|| -> Result<CraftResult> {
            let breakers = self.engine.realm_breakers(&request.realm_id);
            breakers.ensure_account_not_quarantined(&request.account_id)?;

            // Check no duplicate instance IDs across inputs & catalysts.
            let mut seen_inputs = BTreeSet::new();
            for inp in &request.inputs {
                breakers.ensure_template_not_frozen(&inp.template_id)?;
                for &iid in &inp.instance_ids {
                    if !seen_inputs.insert(iid) {
                        return Err(EconomyError::InvalidInput {
                            field: "instance_ids".to_string(),
                            reason: format!("duplicate input instance_id `{iid}`"),
                        });
                    }
                }
            }
            for cat in &request.catalysts {
                breakers.ensure_template_not_frozen(&cat.required_template_id)?;
                if seen_inputs.contains(&cat.instance_id) {
                    return Err(EconomyError::InvalidInput {
                        field: "catalysts".to_string(),
                        reason: format!(
                            "catalyst `{}` cannot also be consumed as an input",
                            cat.instance_id
                        ),
                    });
                }
            }

            // Validate catalysts exist, are owned by crafter, match template, and are unlocked.
            for cat in &request.catalysts {
                let item = self
                    .engine
                    .items
                    .get(&cat.instance_id)
                    .filter(|i| i.realm_id == request.realm_id)
                    .ok_or_else(|| EconomyError::NotFound {
                        entity_type: "item".to_string(),
                        entity_id: cat.instance_id.to_string(),
                    })?;
                if item.account_id != request.account_id {
                    return Err(EconomyError::UnauthorizedOwner {
                        entity_id: item.instance_id.to_string(),
                        expected_account: item.account_id.to_string(),
                        actual_account: request.account_id.to_string(),
                    });
                }
                if item.template_id != cat.required_template_id {
                    return Err(EconomyError::InvalidInput {
                        field: "catalysts".to_string(),
                        reason: format!(
                            "catalyst `{}` has template `{}`, expected `{}`",
                            item.instance_id, item.template_id, cat.required_template_id
                        ),
                    });
                }
                item.ensure_unlocked(now)?;
            }

            // Plan multi-stack input consumptions.
            let mut consumption_plans = Vec::new();
            for inp in &request.inputs {
                let mut stacks = Vec::with_capacity(inp.instance_ids.len());
                for &iid in &inp.instance_ids {
                    let item = self
                        .engine
                        .items
                        .get(&iid)
                        .filter(|i| i.realm_id == request.realm_id)
                        .ok_or_else(|| EconomyError::NotFound {
                            entity_type: "item".to_string(),
                            entity_id: iid.to_string(),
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

            // Validate output template rules (no retired/frozen/oversized outputs).
            let mut resolved_outputs = Vec::with_capacity(request.outputs.len());
            for out in &request.outputs {
                breakers.ensure_template_not_frozen(&out.template_id)?;
                let rule = self
                    .engine
                    .template_rules
                    .get(&(request.realm_id.clone(), out.template_id.clone()));
                validate_new_or_growing_stack(rule, out.quantity, false)?;
                let effective_binding = match rule {
                    Some(r) => out.binding_policy.stricter(r.binding_policy),
                    None => out.binding_policy,
                };
                resolved_outputs.push((out, effective_binding));
            }

            // Plan currency fees across buckets before mutating anything.
            let subj = self
                .engine
                .ensure_subject(&request.realm_id, &request.account_id, now);
            let owner_str = subj.to_string();
            let system_owner = AccountId::new("system")?;

            let mut planned_fees: Vec<(CurrencyId, Vec<CurrencyPosting>)> = Vec::new();
            let mut simulated_debits: BTreeMap<String, i64> = BTreeMap::new();
            for fee in &request.currency_fees {
                let accts: Vec<CurrencyAccount> = self
                    .engine
                    .currency_accounts
                    .values()
                    .filter(|a| {
                        a.realm_id == request.realm_id
                            && a.account_id.as_str() == owner_str
                            && a.character_id == request.character_id
                            && a.currency_id == fee.currency_id
                    })
                    .map(|a| {
                        let mut c = a.clone();
                        if let Some(&debited) = simulated_debits.get(&c.account_key) {
                            c.balance = c.balance.saturating_sub(debited);
                        }
                        c
                    })
                    .collect();

                let legs = plan_spend_split(
                    &accts,
                    &request.account_id,
                    &fee.currency_id,
                    fee.amount,
                    fee.priority,
                    now,
                )?;
                let sink_key = system_sink_stripe(
                    &request.realm_id,
                    "craft_fee",
                    &fee.currency_id,
                    self.engine.next_seq(),
                );
                let mut postings = Vec::with_capacity(legs.len() + 1);
                for leg in legs {
                    let entry = simulated_debits
                        .entry(leg.source_account_key.clone())
                        .or_insert(0);
                    *entry = checked_add_i64(*entry, leg.amount, "craft_fee_sim")?;
                    postings.push(CurrencyPosting {
                        account_key: leg.source_account_key,
                        delta: -leg.amount,
                    });
                }
                postings.push(CurrencyPosting {
                    account_key: sink_key,
                    delta: fee.amount,
                });
                planned_fees.push((fee.currency_id.clone(), postings));
            }

            // All validations succeeded — apply mutations atomically!
            let tx_id = self.engine.new_tx_id(now);
            let mut all_postings = Vec::new();
            for (cur_id, postings) in planned_fees {
                if let Some(sink_leg) = postings.last() {
                    self.engine.ensure_currency_account(
                        sink_leg.account_key.clone(),
                        &request.realm_id,
                        &system_owner,
                        None,
                        &cur_id,
                        CurrencyBucket::Free,
                        None,
                        true,
                    );
                }
                self.engine
                    .apply_postings(&request.realm_id, &cur_id, &postings)?;
                all_postings.extend(postings);
            }

            let mut entity_refs = vec![EntityRef::new(EntityType::Account, owner_str.clone())];
            for plan in &consumption_plans {
                entity_refs.push(EntityRef::new(
                    EntityType::Item,
                    plan.instance_id.to_string(),
                ));
                if let Some(orig) = self.engine.items.get(&plan.instance_id).cloned() {
                    self.engine
                        .emit_lazy_unlock_if_expired(&orig, subj, tx_id, corr, now);
                    if plan.remaining_qty == 0 {
                        self.engine.items.remove(&plan.instance_id);
                    } else if let Some(stored) = self.engine.items.get_mut(&plan.instance_id) {
                        stored.quantity = plan.remaining_qty;
                        stored.lock = None;
                        stored.version += 1;
                    }
                }
            }

            let mut minted_outputs = Vec::with_capacity(resolved_outputs.len());
            for (out, binding) in resolved_outputs {
                let iid = self.engine.new_instance_id(now);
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
                self.engine.items.insert(iid, item.clone());
                entity_refs.push(EntityRef::new(EntityType::Item, iid.to_string()));
                minted_outputs.push(item);
            }

            let output_snaps: Vec<Value> = minted_outputs
                .iter()
                .map(|it| item_event_snapshot(it, subj))
                .collect();
            self.engine.record_event(
                &request.realm_id,
                tx_id,
                corr,
                None,
                Some(idempotency_key),
                Some(owner_str),
                request.character_id.clone(),
                EventSource::PlayerRpc,
                EventType::ItemCrafted,
                Some(request.recipe_id.clone()),
                None,
                Some(json!({
                    "recipe_id": &request.recipe_id,
                    "rng_seed": &request.rng_seed,
                    "consumed": &consumption_plans,
                    "minted_outputs": output_snaps,
                    "currency_postings": &all_postings,
                })),
                entity_refs,
                now,
            );

            Ok(CraftResult {
                tx_id,
                recipe_id: request.recipe_id.clone(),
                rng_seed: request.rng_seed.clone(),
                consumed: consumption_plans,
                minted_outputs,
                currency_postings: all_postings,
            })
        })();

        match res {
            Ok(val) => {
                self.engine.store_idempotency(
                    &request.realm_id,
                    idempotency_key,
                    req_hash,
                    &val,
                    now,
                )?;
                Ok(val)
            }
            Err(err) => {
                self.engine.record_rejection(
                    &request.realm_id,
                    corr,
                    Some(idempotency_key),
                    Some(&request.account_id),
                    Some(EntityType::Account),
                    Some(request.account_id.to_string()),
                    "craft",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }

    /// Creates a lock-free optimistic [`PreparedCraftToken`] for Python/JS pre-commit validation.
    pub fn prepare_craft(&mut self, request: CraftRequest) -> Result<PreparedCraftToken> {
        request.validate()?;
        let now = self.engine.clock.now();
        let mut versions = BTreeMap::new();
        for inp in &request.inputs {
            for &iid in &inp.instance_ids {
                let item = self
                    .engine
                    .items
                    .get(&iid)
                    .filter(|i| i.realm_id == request.realm_id)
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
                .engine
                .items
                .get(&cat.instance_id)
                .filter(|i| i.realm_id == request.realm_id)
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "item".to_string(),
                    entity_id: cat.instance_id.to_string(),
                })?;
            item.ensure_unlocked(now)?;
            versions.insert(cat.instance_id, item.version);
        }
        Ok(PreparedCraftToken {
            token_id: self.engine.new_prepared_token_id(now),
            request,
            item_versions: versions,
            issued_at: now,
            expires_at: now + self.engine.config.prepared_token_ttl,
        })
    }

    /// Re-verifies every item version in `token` and atomically executes the craft.
    pub fn commit_prepared_craft(
        &mut self,
        token: &PreparedCraftToken,
        idempotency_key: &IdempotencyKey,
    ) -> Result<CraftResult> {
        let req_hash = canonical_request_hash("craft", &token.request)?;
        if let Some(cached) = self.engine.check_idempotency::<CraftResult>(
            &token.request.realm_id,
            idempotency_key,
            &req_hash,
        )? {
            return Ok(cached);
        }
        let now = self.engine.clock.now();
        token.ensure_valid_at(now)?;
        for (&iid, &expected) in &token.item_versions {
            let item = self
                .engine
                .items
                .get(&iid)
                .filter(|i| i.realm_id == token.request.realm_id)
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "item".to_string(),
                    entity_id: iid.to_string(),
                })?;
            if item.version != expected {
                return Err(EconomyError::StaleVersion {
                    entity_id: iid.to_string(),
                    expected,
                    actual: item.version,
                });
            }
        }
        self.craft(&token.request, idempotency_key)
    }

    /// Posts an item to the escrow-backed auction house, locking the item and escrowing any deposit.
    pub fn create_auction(
        &mut self,
        request: &PostAuctionRequest,
        idempotency_key: &IdempotencyKey,
    ) -> Result<AuctionListing> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash("create_auction", request)?;
        if let Some(cached) = self.engine.check_idempotency::<AuctionListing>(
            &request.realm_id,
            idempotency_key,
            &req_hash,
        )? {
            return Ok(cached);
        }

        let res = (|| -> Result<AuctionListing> {
            let bucket_tag = request.validate(now)?;
            let breakers = self.engine.realm_breakers(&request.realm_id);
            breakers.ensure_auctions_open()?;
            breakers.ensure_account_not_quarantined(&request.seller_account_id)?;

            let active_cnt = self
                .engine
                .count_active_listings(&request.realm_id, &request.seller_account_id);
            if active_cnt >= self.engine.config.max_active_listings_per_account {
                return Err(EconomyError::CapExceeded {
                    cap: "max_active_listings".to_string(),
                    limit: self.engine.config.max_active_listings_per_account,
                    current: active_cnt + 1,
                });
            }

            let item = self
                .engine
                .items
                .get(&request.instance_id)
                .filter(|i| i.realm_id == request.realm_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "item".to_string(),
                    entity_id: request.instance_id.to_string(),
                })?;
            if item.account_id != request.seller_account_id {
                return Err(EconomyError::UnauthorizedOwner {
                    entity_id: item.instance_id.to_string(),
                    expected_account: item.account_id.to_string(),
                    actual_account: request.seller_account_id.to_string(),
                });
            }
            breakers.ensure_template_not_frozen(&item.template_id)?;
            item.ensure_unlocked(now)?;

            // Bound items cannot be auctioned to third-party accounts.
            let rule = self
                .engine
                .template_rules
                .get(&(request.realm_id.clone(), item.template_id.clone()));
            let dummy_buyer = AccountId::new("__auction_market__")?;
            validate_transfer_binding(&item, &dummy_buyer, None, rule)?;

            let seller_subj =
                self.engine
                    .ensure_subject(&request.realm_id, &request.seller_account_id, now);
            let seller_owner_str = seller_subj.to_string();
            let listing_id = self.engine.new_listing_id(now);
            let tx_id = self.engine.new_tx_id(now);
            let escrow_owner = AccountId::new("escrow")?;

            // Escrow listing deposit if > 0.
            let mut deposit_legs = Vec::new();
            if request.listing_deposit > 0 {
                let seller_accts: Vec<CurrencyAccount> = self
                    .engine
                    .currency_accounts
                    .values()
                    .filter(|a| {
                        a.realm_id == request.realm_id
                            && a.account_id.as_str() == seller_owner_str
                            && a.character_id == request.seller_character_id
                            && a.currency_id == request.currency_id
                    })
                    .cloned()
                    .collect();
                let planned = plan_spend_split(
                    &seller_accts,
                    &request.seller_account_id,
                    &request.currency_id,
                    request.listing_deposit,
                    request.deposit_spend_priority,
                    now,
                )?;
                let dep_key = escrow_auction_deposit_account_key(
                    &request.realm_id,
                    listing_id,
                    &request.currency_id,
                );
                self.engine.ensure_currency_account(
                    dep_key.clone(),
                    &request.realm_id,
                    &escrow_owner,
                    None,
                    &request.currency_id,
                    CurrencyBucket::Free,
                    None,
                    false,
                );
                let mut postings = Vec::with_capacity(planned.len() + 1);
                for leg in planned {
                    postings.push(CurrencyPosting {
                        account_key: leg.source_account_key.clone(),
                        delta: -leg.amount,
                    });
                    deposit_legs.push(EscrowCurrencyLeg {
                        source_account_key: leg.source_account_key,
                        bucket: leg.bucket,
                        expires_at: leg.expires_at,
                        amount: leg.amount,
                    });
                }
                postings.push(CurrencyPosting {
                    account_key: dep_key,
                    delta: request.listing_deposit,
                });
                self.engine
                    .apply_postings(&request.realm_id, &request.currency_id, &postings)?;
            }

            self.engine
                .emit_lazy_unlock_if_expired(&item, seller_subj, tx_id, corr, now);
            let mut locked_item = item.clone();
            locked_item.lock = Some(ItemLock {
                kind: LockKind::Auction,
                lock_ref: LockRef::new(listing_id.to_string())?,
                expires_at: None,
            });
            locked_item.version += 1;
            self.engine
                .items
                .insert(locked_item.instance_id, locked_item);

            let listing = AuctionListing {
                listing_id,
                realm_id: request.realm_id.clone(),
                seller_account_id: request.seller_account_id.clone(),
                seller_character_id: request.seller_character_id.clone(),
                instance_id: item.instance_id,
                template_id: item.template_id,
                valuation_bucket: bucket_tag,
                quantity: item.quantity,
                metadata: item.metadata,
                currency_id: request.currency_id.clone(),
                starting_bid: request.starting_bid,
                min_increment: request.min_increment,
                buyout_price: request.buyout_price,
                listing_deposit: request.listing_deposit,
                deposit_escrow_legs: deposit_legs,
                tax_bps: request.tax_bps,
                extend_on_late_bid_secs: request.extend_on_late_bid_secs,
                highest_bidder_account_id: None,
                highest_bidder_character_id: None,
                highest_bidder_receive_container: None,
                highest_bid: None,
                bid_escrow_legs: Vec::new(),
                status: AuctionStatus::Active,
                payout_status: PayoutStatus::None,
                payout_hold_until: None,
                payout_amount: 0,
                payout_escrow_legs: Vec::new(),
                version: 1,
                created_at: now,
                expires_at: request.expires_at,
                closed_at: None,
            };

            self.engine.auctions.insert(listing_id, listing.clone());
            self.engine.record_event(
                &request.realm_id,
                tx_id,
                corr,
                None,
                Some(idempotency_key),
                Some(seller_owner_str.clone()),
                request.seller_character_id.clone(),
                EventSource::PlayerRpc,
                EventType::AuctionPosted,
                None,
                None,
                Some(auction_event_snapshot(&listing, seller_subj, None)),
                vec![
                    EntityRef::new(EntityType::Listing, listing_id.to_string()),
                    EntityRef::new(EntityType::Item, item.instance_id.to_string()),
                    EntityRef::new(EntityType::Account, seller_owner_str),
                ],
                now,
            );
            Ok(listing)
        })();

        match res {
            Ok(val) => {
                self.engine.store_idempotency(
                    &request.realm_id,
                    idempotency_key,
                    req_hash,
                    &val,
                    now,
                )?;
                Ok(val)
            }
            Err(err) => {
                self.engine.record_rejection(
                    &request.realm_id,
                    corr,
                    Some(idempotency_key),
                    Some(&request.seller_account_id),
                    Some(EntityType::Item),
                    Some(request.instance_id.to_string()),
                    "create_auction",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }

    /// Places a bid on an active auction listing, atomically escrowing the new bid,
    /// refunding any outbid previous bidder's exact bucket legs, and applying soft-close extension.
    #[allow(clippy::too_many_arguments)]
    pub fn place_bid(
        &mut self,
        realm_id: &RealmId,
        listing_id: ListingId,
        bidder_account: &AccountId,
        bidder_character: Option<CharacterId>,
        receive_container: ContainerId,
        bid_amount: i64,
        priority: SpendPriority,
        idempotency_key: &IdempotencyKey,
    ) -> Result<AuctionBidResult> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "place_bid",
            &json!({
                "realm_id": realm_id, "listing_id": listing_id, "bidder": bidder_account,
                "bidder_char": &bidder_character, "recv": &receive_container,
                "bid_amount": bid_amount, "priority": priority
            }),
        )?;
        if let Some(cached) = self.engine.check_idempotency::<AuctionBidResult>(
            realm_id,
            idempotency_key,
            &req_hash,
        )? {
            return Ok(cached);
        }

        let res = (|| -> Result<AuctionBidResult> {
            let breakers = self.engine.realm_breakers(realm_id);
            breakers.ensure_auctions_open()?;
            breakers.ensure_account_not_quarantined(bidder_account)?;

            let mut listing = self
                .engine
                .auctions
                .get(&listing_id)
                .filter(|l| &l.realm_id == realm_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "listing".to_string(),
                    entity_id: listing_id.to_string(),
                })?;
            listing.ensure_active_and_live(now, "place_bid")?;
            breakers.ensure_template_not_frozen(&listing.template_id)?;

            if &listing.seller_account_id == bidder_account {
                return Err(EconomyError::InvalidInput {
                    field: "bidder_account".to_string(),
                    reason: "seller cannot bid on their own listing".to_string(),
                });
            }
            let min_required = listing.minimum_next_bid()?;
            if bid_amount < min_required {
                return Err(EconomyError::BidTooLow {
                    listing_id,
                    min_required,
                    offered: bid_amount,
                });
            }

            let bidder_subj = self.engine.ensure_subject(realm_id, bidder_account, now);
            let bidder_owner_str = bidder_subj.to_string();
            let seller_subj = self
                .engine
                .ensure_subject(realm_id, &listing.seller_account_id, now);
            let prev_bidder_subj = listing
                .highest_bidder_account_id
                .as_ref()
                .map(|acc| self.engine.ensure_subject(realm_id, acc, now));

            let bid_key =
                escrow_auction_bid_account_key(realm_id, listing_id, &listing.currency_id);
            let escrow_owner = AccountId::new("escrow")?;
            self.engine.ensure_currency_account(
                bid_key.clone(),
                realm_id,
                &escrow_owner,
                None,
                &listing.currency_id,
                CurrencyBucket::Free,
                None,
                false,
            );

            // Simulate refunding previous bidder first so self-outbidding sees refunded balance cleanly.
            let prev_bid_amt = listing.highest_bid.unwrap_or(0);
            let prev_legs = listing.bid_escrow_legs.clone();
            let mut refund_credit_map: BTreeMap<String, i64> = BTreeMap::new();
            for leg in &prev_legs {
                *refund_credit_map
                    .entry(leg.source_account_key.clone())
                    .or_insert(0) += leg.amount;
            }

            let bidder_accts: Vec<CurrencyAccount> = self
                .engine
                .currency_accounts
                .values()
                .filter(|a| {
                    &a.realm_id == realm_id
                        && a.account_id.as_str() == bidder_owner_str
                        && a.character_id == bidder_character
                        && a.currency_id == listing.currency_id
                })
                .map(|a| {
                    let mut c = a.clone();
                    if let Some(&credit) = refund_credit_map.get(&c.account_key) {
                        c.balance = c.balance.saturating_add(credit);
                    }
                    c
                })
                .collect();

            let planned = plan_spend_split(
                &bidder_accts,
                bidder_account,
                &listing.currency_id,
                bid_amount,
                priority,
                now,
            )?;

            let mut postings = Vec::new();
            if prev_bid_amt > 0 {
                postings.push(CurrencyPosting {
                    account_key: bid_key.clone(),
                    delta: -prev_bid_amt,
                });
                for leg in &prev_legs {
                    postings.push(CurrencyPosting {
                        account_key: leg.source_account_key.clone(),
                        delta: leg.amount,
                    });
                }
            }

            let mut new_legs = Vec::with_capacity(planned.len());
            for leg in planned {
                postings.push(CurrencyPosting {
                    account_key: leg.source_account_key.clone(),
                    delta: -leg.amount,
                });
                new_legs.push(EscrowCurrencyLeg {
                    source_account_key: leg.source_account_key,
                    bucket: leg.bucket,
                    expires_at: leg.expires_at,
                    amount: leg.amount,
                });
            }
            postings.push(CurrencyPosting {
                account_key: bid_key,
                delta: bid_amount,
            });

            self.engine
                .apply_postings(realm_id, &listing.currency_id, &postings)?;

            let old_expires_at = listing.expires_at;
            let soft_close_extended = listing.maybe_extend_soft_close(now);
            listing.highest_bidder_account_id = Some(bidder_account.clone());
            listing.highest_bidder_character_id = bidder_character.clone();
            listing.highest_bidder_receive_container = Some(receive_container);
            listing.highest_bid = Some(bid_amount);
            listing.bid_escrow_legs = new_legs;
            listing.version += 1;
            self.engine.auctions.insert(listing_id, listing.clone());

            let tx_id = self.engine.new_tx_id(now);
            let bid_ev = self.engine.record_event(
                realm_id,
                tx_id,
                corr,
                None,
                Some(idempotency_key),
                Some(bidder_owner_str.clone()),
                bidder_character,
                EventSource::PlayerRpc,
                EventType::AuctionBidPlaced,
                None,
                None,
                Some(auction_event_snapshot(
                    &listing,
                    seller_subj,
                    Some(bidder_subj),
                )),
                vec![
                    EntityRef::new(EntityType::Listing, listing_id.to_string()),
                    EntityRef::new(EntityType::Account, bidder_owner_str),
                    EntityRef::new(EntityType::Account, seller_subj.to_string()),
                ],
                now,
            );

            if let Some(prev_subj) = prev_bidder_subj
                && prev_bid_amt > 0
            {
                self.engine.record_event(
                    realm_id,
                    tx_id,
                    corr,
                    Some(bid_ev),
                    Some(idempotency_key),
                    Some(prev_subj.to_string()),
                    None,
                    EventSource::PlayerRpc,
                    EventType::AuctionOutbidRefunded,
                    None,
                    None,
                    Some(json!({
                        "listing_id": listing_id,
                        "refunded_subject_id": prev_subj,
                        "refunded_amount": prev_bid_amt,
                    })),
                    vec![
                        EntityRef::new(EntityType::Listing, listing_id.to_string()),
                        EntityRef::new(EntityType::Account, prev_subj.to_string()),
                    ],
                    now,
                );
            }

            if soft_close_extended {
                self.engine.record_event(
                    realm_id,
                    tx_id,
                    corr,
                    Some(bid_ev),
                    Some(idempotency_key),
                    None,
                    None,
                    EventSource::PlayerRpc,
                    EventType::AuctionSoftCloseExtended,
                    None,
                    Some(json!({ "expires_at": old_expires_at })),
                    Some(json!({ "expires_at": listing.expires_at })),
                    vec![EntityRef::new(EntityType::Listing, listing_id.to_string())],
                    now,
                );
            }

            Ok(AuctionBidResult {
                listing,
                postings,
                soft_close_extended,
            })
        })();

        match res {
            Ok(val) => {
                self.engine
                    .store_idempotency(realm_id, idempotency_key, req_hash, &val, now)?;
                Ok(val)
            }
            Err(err) => {
                self.engine.record_rejection(
                    realm_id,
                    corr,
                    Some(idempotency_key),
                    Some(bidder_account),
                    Some(EntityType::Listing),
                    Some(listing_id.to_string()),
                    "place_bid",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }

    /// Instantly buys out an active listing at `buyout_price`, refunding any active bidder,
    /// returning the seller's deposit, burning marketplace tax, and delivering the item.
    #[allow(clippy::too_many_arguments)]
    pub fn buyout_auction(
        &mut self,
        realm_id: &RealmId,
        listing_id: ListingId,
        buyer_account: &AccountId,
        buyer_character: Option<CharacterId>,
        receive_container: ContainerId,
        priority: SpendPriority,
        idempotency_key: &IdempotencyKey,
    ) -> Result<AuctionSettlementResult> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "buyout_auction",
            &json!({
                "realm_id": realm_id, "listing_id": listing_id, "buyer": buyer_account,
                "buyer_char": &buyer_character, "recv": &receive_container, "priority": priority
            }),
        )?;
        if let Some(cached) = self.engine.check_idempotency::<AuctionSettlementResult>(
            realm_id,
            idempotency_key,
            &req_hash,
        )? {
            return Ok(cached);
        }

        let res = (|| -> Result<AuctionSettlementResult> {
            let breakers = self.engine.realm_breakers(realm_id);
            breakers.ensure_auctions_open()?;
            breakers.ensure_account_not_quarantined(buyer_account)?;

            let listing = self
                .engine
                .auctions
                .get(&listing_id)
                .filter(|l| &l.realm_id == realm_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "listing".to_string(),
                    entity_id: listing_id.to_string(),
                })?;
            listing.ensure_active_and_live(now, "buyout_auction")?;
            breakers.ensure_template_not_frozen(&listing.template_id)?;

            if &listing.seller_account_id == buyer_account {
                return Err(EconomyError::InvalidInput {
                    field: "buyer_account".to_string(),
                    reason: "seller cannot buy out their own listing".to_string(),
                });
            }
            let buyout_price = listing
                .buyout_price
                .ok_or_else(|| EconomyError::InvalidInput {
                    field: "buyout_price".to_string(),
                    reason: "listing does not allow instant buyout".to_string(),
                })?;

            // Refund any existing highest bidder first (atomically inside this op).
            let tx_id = self.engine.new_tx_id(now);
            let prev_bid_amt = listing.highest_bid.unwrap_or(0);
            if prev_bid_amt > 0 {
                let bid_key =
                    escrow_auction_bid_account_key(realm_id, listing_id, &listing.currency_id);
                let mut refund_postings = vec![CurrencyPosting {
                    account_key: bid_key,
                    delta: -prev_bid_amt,
                }];
                for leg in &listing.bid_escrow_legs {
                    refund_postings.push(CurrencyPosting {
                        account_key: leg.source_account_key.clone(),
                        delta: leg.amount,
                    });
                }
                self.engine
                    .apply_postings(realm_id, &listing.currency_id, &refund_postings)?;
                if let Some(prev_acc) = &listing.highest_bidder_account_id {
                    let prev_subj = self.engine.ensure_subject(realm_id, prev_acc, now);
                    self.engine.record_event(
                        realm_id,
                        tx_id,
                        corr,
                        None,
                        Some(idempotency_key),
                        Some(prev_subj.to_string()),
                        None,
                        EventSource::PlayerRpc,
                        EventType::AuctionOutbidRefunded,
                        Some("buyout_refund".to_string()),
                        None,
                        Some(json!({
                            "listing_id": listing_id,
                            "refunded_subject_id": prev_subj,
                            "refunded_amount": prev_bid_amt,
                        })),
                        vec![
                            EntityRef::new(EntityType::Listing, listing_id.to_string()),
                            EntityRef::new(EntityType::Account, prev_subj.to_string()),
                        ],
                        now,
                    );
                }
            }

            let buyer_subj = self.engine.ensure_subject(realm_id, buyer_account, now);
            let buyer_owner_str = buyer_subj.to_string();
            let buyer_accts: Vec<CurrencyAccount> = self
                .engine
                .currency_accounts
                .values()
                .filter(|a| {
                    &a.realm_id == realm_id
                        && a.account_id.as_str() == buyer_owner_str
                        && a.character_id == buyer_character
                        && a.currency_id == listing.currency_id
                })
                .cloned()
                .collect();
            let planned = plan_spend_split(
                &buyer_accts,
                buyer_account,
                &listing.currency_id,
                buyout_price,
                priority,
                now,
            )?;
            let pay_legs: Vec<EscrowCurrencyLeg> = planned
                .into_iter()
                .map(|l| EscrowCurrencyLeg {
                    source_account_key: l.source_account_key,
                    bucket: l.bucket,
                    expires_at: l.expires_at,
                    amount: l.amount,
                })
                .collect();

            let hold = listing.payout_hold_until;
            self.engine.settle_sold_auction(
                listing_id,
                buyer_account,
                buyer_character,
                receive_container,
                buyout_price,
                pay_legs,
                "direct".to_string(),
                EventType::AuctionBuyout,
                EventSource::PlayerRpc,
                Some(idempotency_key),
                hold,
                tx_id,
                corr,
                now,
            )
        })();

        match res {
            Ok(val) => {
                self.engine
                    .store_idempotency(realm_id, idempotency_key, req_hash, &val, now)?;
                Ok(val)
            }
            Err(err) => {
                self.engine.record_rejection(
                    realm_id,
                    corr,
                    Some(idempotency_key),
                    Some(buyer_account),
                    Some(EntityType::Listing),
                    Some(listing_id.to_string()),
                    "buyout_auction",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }

    /// Creates a lock-free optimistic [`PreparedAuctionBuyoutToken`] for cross-FFI validation.
    pub fn prepare_auction_buyout(
        &mut self,
        realm_id: &RealmId,
        listing_id: ListingId,
        buyer_account_id: AccountId,
        buyer_character_id: Option<CharacterId>,
        receive_container: ContainerId,
    ) -> Result<PreparedAuctionBuyoutToken> {
        let now = self.engine.clock.now();
        let breakers = self.engine.realm_breakers(realm_id);
        breakers.ensure_auctions_open()?;
        breakers.ensure_account_not_quarantined(&buyer_account_id)?;
        let listing = self
            .engine
            .auctions
            .get(&listing_id)
            .filter(|l| &l.realm_id == realm_id)
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "listing".to_string(),
                entity_id: listing_id.to_string(),
            })?;
        listing.ensure_active_and_live(now, "prepare_auction_buyout")?;
        breakers.ensure_template_not_frozen(&listing.template_id)?;
        if listing.seller_account_id == buyer_account_id {
            return Err(EconomyError::InvalidInput {
                field: "buyer_account".to_string(),
                reason: "seller cannot buy out their own listing".to_string(),
            });
        }
        let expected_buyout_price =
            listing
                .buyout_price
                .ok_or_else(|| EconomyError::InvalidInput {
                    field: "buyout_price".to_string(),
                    reason: "listing does not allow instant buyout".to_string(),
                })?;
        let item =
            self.engine
                .items
                .get(&listing.instance_id)
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "item".to_string(),
                    entity_id: listing.instance_id.to_string(),
                })?;
        let listing_version = listing.version;
        let item_version = item.version;
        Ok(PreparedAuctionBuyoutToken {
            token_id: self.engine.new_prepared_token_id(now),
            realm_id: realm_id.clone(),
            listing_id,
            expected_listing_version: listing_version,
            expected_item_version: item_version,
            expected_buyout_price,
            buyer_account_id,
            buyer_character_id,
            receive_container,
            issued_at: now,
            expires_at: now + self.engine.config.prepared_token_ttl,
        })
    }

    /// Re-verifies listing & item versions in `token` and executes instant buyout atomically.
    pub fn commit_prepared_auction_buyout(
        &mut self,
        token: &PreparedAuctionBuyoutToken,
        priority: SpendPriority,
        idempotency_key: &IdempotencyKey,
    ) -> Result<AuctionSettlementResult> {
        let req_hash = canonical_request_hash(
            "buyout_auction",
            &json!({
                "realm_id": &token.realm_id, "listing_id": token.listing_id, "buyer": &token.buyer_account_id,
                "buyer_char": &token.buyer_character_id, "recv": &token.receive_container, "priority": priority
            }),
        )?;
        if let Some(cached) = self.engine.check_idempotency::<AuctionSettlementResult>(
            &token.realm_id,
            idempotency_key,
            &req_hash,
        )? {
            return Ok(cached);
        }
        let now = self.engine.clock.now();
        token.ensure_valid_at(now)?;
        let listing = self
            .engine
            .auctions
            .get(&token.listing_id)
            .filter(|l| l.realm_id == token.realm_id)
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "listing".to_string(),
                entity_id: token.listing_id.to_string(),
            })?;
        if listing.version != token.expected_listing_version {
            return Err(EconomyError::StaleVersion {
                entity_id: token.listing_id.to_string(),
                expected: token.expected_listing_version,
                actual: listing.version,
            });
        }
        let item =
            self.engine
                .items
                .get(&listing.instance_id)
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "item".to_string(),
                    entity_id: listing.instance_id.to_string(),
                })?;
        if item.version != token.expected_item_version {
            return Err(EconomyError::StaleVersion {
                entity_id: item.instance_id.to_string(),
                expected: token.expected_item_version,
                actual: item.version,
            });
        }
        self.buyout_auction(
            &token.realm_id,
            token.listing_id,
            &token.buyer_account_id,
            token.buyer_character_id.clone(),
            token.receive_container.clone(),
            priority,
            idempotency_key,
        )
    }

    /// Cancels an active auction listing with zero bids, unlocking the item and forfeiting any deposit.
    pub fn cancel_auction(
        &mut self,
        realm_id: &RealmId,
        listing_id: ListingId,
        seller_account: &AccountId,
        idempotency_key: &IdempotencyKey,
    ) -> Result<AuctionListing> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "cancel_auction",
            &json!({ "realm_id": realm_id, "listing_id": listing_id, "seller": seller_account }),
        )?;
        if let Some(cached) =
            self.engine
                .check_idempotency::<AuctionListing>(realm_id, idempotency_key, &req_hash)?
        {
            return Ok(cached);
        }

        let res = (|| -> Result<AuctionListing> {
            let mut listing = self
                .engine
                .auctions
                .get(&listing_id)
                .filter(|l| &l.realm_id == realm_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "listing".to_string(),
                    entity_id: listing_id.to_string(),
                })?;
            listing.ensure_active_and_live(now, "cancel_auction")?;
            if &listing.seller_account_id != seller_account {
                return Err(EconomyError::UnauthorizedOwner {
                    entity_id: listing_id.to_string(),
                    expected_account: listing.seller_account_id.to_string(),
                    actual_account: seller_account.to_string(),
                });
            }
            if listing.highest_bid.is_some() {
                return Err(EconomyError::InvalidAuctionState {
                    listing_id,
                    state: listing.status,
                    action: "cancel_auction_with_bids".to_string(),
                });
            }

            // Forfeit posting deposit to striped sink on cancellation (anti-spam).
            if listing.listing_deposit > 0 {
                let dep_key =
                    escrow_auction_deposit_account_key(realm_id, listing_id, &listing.currency_id);
                let sink_key = system_sink_stripe(
                    realm_id,
                    "auction_deposit_forfeit",
                    &listing.currency_id,
                    self.engine.next_seq(),
                );
                let system_owner = AccountId::new("system")?;
                self.engine.ensure_currency_account(
                    sink_key.clone(),
                    realm_id,
                    &system_owner,
                    None,
                    &listing.currency_id,
                    CurrencyBucket::Free,
                    None,
                    true,
                );
                let postings = vec![
                    CurrencyPosting {
                        account_key: dep_key,
                        delta: -listing.listing_deposit,
                    },
                    CurrencyPosting {
                        account_key: sink_key,
                        delta: listing.listing_deposit,
                    },
                ];
                self.engine
                    .apply_postings(realm_id, &listing.currency_id, &postings)?;
                listing.deposit_escrow_legs.clear();
            }

            if let Some(item) = self.engine.items.get_mut(&listing.instance_id) {
                item.lock = None;
                item.version += 1;
            }
            listing.status = AuctionStatus::Cancelled;
            listing.closed_at = Some(now);
            listing.version += 1;
            self.engine.auctions.insert(listing_id, listing.clone());

            let seller_subj = self.engine.ensure_subject(realm_id, seller_account, now);
            let tx_id = self.engine.new_tx_id(now);
            self.engine.record_event(
                realm_id,
                tx_id,
                corr,
                None,
                Some(idempotency_key),
                Some(seller_subj.to_string()),
                listing.seller_character_id.clone(),
                EventSource::PlayerRpc,
                EventType::AuctionCancelled,
                None,
                None,
                Some(auction_event_snapshot(&listing, seller_subj, None)),
                vec![
                    EntityRef::new(EntityType::Listing, listing_id.to_string()),
                    EntityRef::new(EntityType::Item, listing.instance_id.to_string()),
                    EntityRef::new(EntityType::Account, seller_subj.to_string()),
                ],
                now,
            );
            Ok(listing)
        })();

        match res {
            Ok(val) => {
                self.engine
                    .store_idempotency(realm_id, idempotency_key, req_hash, &val, now)?;
                Ok(val)
            }
            Err(err) => {
                self.engine.record_rejection(
                    realm_id,
                    corr,
                    Some(idempotency_key),
                    Some(seller_account),
                    Some(EntityType::Listing),
                    Some(listing_id.to_string()),
                    "cancel_auction",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }

    /// CQRS search query over active, non-expired auction listings.
    pub fn search_auctions(&self, filter: &AuctionSearchFilter) -> Vec<AuctionSearchRow> {
        let now = self.engine.clock.now();
        let cap = filter.limit.clamp(1, 200);
        let mut rows: Vec<AuctionSearchRow> = self
            .engine
            .auctions
            .values()
            .filter(|l| {
                l.realm_id == filter.realm_id
                    && l.status == AuctionStatus::Active
                    && l.expires_at > now
                    && filter
                        .template_id
                        .as_ref()
                        .is_none_or(|t| &l.template_id == t)
                    && filter
                        .valuation_bucket
                        .as_deref()
                        .is_none_or(|b| l.valuation_bucket == b)
                    && filter
                        .currency_id
                        .as_ref()
                        .is_none_or(|c| &l.currency_id == c)
                    && filter
                        .max_buyout_price
                        .is_none_or(|max| l.buyout_price.is_some_and(|bp| bp <= max))
                    && filter
                        .metadata_contains
                        .as_ref()
                        .is_none_or(|needle| json_contains(&l.metadata, needle))
            })
            .map(|l| AuctionSearchRow {
                listing_id: l.listing_id,
                realm_id: l.realm_id.clone(),
                template_id: l.template_id.clone(),
                valuation_bucket: l.valuation_bucket.clone(),
                quantity: l.quantity,
                currency_id: l.currency_id.clone(),
                current_price: l.highest_bid.unwrap_or(l.starting_bid),
                buyout_price: l.buyout_price,
                expires_at: l.expires_at,
                metadata: l.metadata.clone(),
            })
            .collect();
        rows.sort_by_key(|r| (r.current_price, r.expires_at, r.listing_id));
        rows.truncate(cap);
        rows
    }
}

impl MemoryAdminOps<'_> {
    /// Grants currency linked to an external IAP `provider_tx_id` (enabling chargeback clawbacks).
    #[allow(clippy::too_many_arguments)]
    pub fn grant_currency_with_provider(
        &mut self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        provider_tx_id: ProviderTxId,
        account_id: &AccountId,
        character_id: Option<CharacterId>,
        currency_id: &CurrencyId,
        bucket: CurrencyBucket,
        expires_at: Option<DateTime<Utc>>,
        amount: i64,
        idempotency_key: &IdempotencyKey,
    ) -> Result<CurrencyTransferResult> {
        let now = self.engine.clock.now();
        let res = self.grant_currency(
            ctx,
            realm_id,
            account_id,
            character_id.clone(),
            currency_id,
            bucket,
            expires_at,
            amount,
            idempotency_key,
        )?;
        let subj = self.engine.ensure_subject(realm_id, account_id, now);
        self.engine
            .iap_grants
            .entry((realm_id.clone(), provider_tx_id.clone()))
            .or_insert(IapGrantRecord {
                provider_tx_id,
                realm_id: realm_id.clone(),
                tx_id: res.tx_id,
                subject_id: subj,
                account_id: Some(account_id.clone()),
                character_id,
                currency_id: currency_id.clone(),
                bucket,
                expires_at,
                amount,
                granted_at: now,
                clawed_back_at: None,
            });
        Ok(res)
    }

    /// Claws back an external IAP grant by `provider_tx_id`, allowing negative debt if spent
    /// and optionally auto-quarantining the account.
    pub fn execute_chargeback_clawback(
        &mut self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        provider_tx_id: &ProviderTxId,
        auto_quarantine: bool,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ChargebackResult> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "admin_chargeback_clawback",
            &json!({
                "realm_id": realm_id,
                "provider_tx_id": provider_tx_id,
                "auto_quarantine": auto_quarantine
            }),
        )?;
        if let Some(cached) = self.engine.check_idempotency::<ChargebackResult>(
            realm_id,
            idempotency_key,
            &req_hash,
        )? {
            return Ok(cached);
        }

        let grant = self
            .engine
            .iap_grants
            .get(&(realm_id.clone(), provider_tx_id.clone()))
            .cloned()
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "iap_grant".to_string(),
                entity_id: provider_tx_id.to_string(),
            })?;
        if grant.clawed_back_at.is_some() {
            return Err(EconomyError::AlreadyClawedBack {
                provider_tx_id: provider_tx_id.to_string(),
            });
        }

        let owner_str = grant.subject_id.to_string();
        let owner_id = AccountId::new(owner_str.clone())?;
        let player_key = player_currency_account_key(
            realm_id,
            &owner_str,
            grant.character_id.as_ref(),
            &grant.currency_id,
            grant.bucket,
            grant.expires_at,
        );
        self.engine.ensure_currency_account(
            player_key.clone(),
            realm_id,
            &owner_id,
            grant.character_id.clone(),
            &grant.currency_id,
            grant.bucket,
            grant.expires_at,
            true,
        );
        if let Some(acct) = self.engine.currency_accounts.get_mut(&player_key) {
            acct.allow_negative = true;
        }

        let sink_key = system_sink_stripe(
            realm_id,
            "chargeback",
            &grant.currency_id,
            self.engine.next_seq(),
        );
        let system_owner = AccountId::new("system")?;
        self.engine.ensure_currency_account(
            sink_key.clone(),
            realm_id,
            &system_owner,
            None,
            &grant.currency_id,
            CurrencyBucket::Free,
            None,
            true,
        );

        let postings = vec![
            CurrencyPosting {
                account_key: player_key.clone(),
                delta: -grant.amount,
            },
            CurrencyPosting {
                account_key: sink_key,
                delta: grant.amount,
            },
        ];
        self.engine
            .apply_postings(realm_id, &grant.currency_id, &postings)?;
        let resulting_balance = self
            .engine
            .currency_accounts
            .get(&player_key)
            .map_or(0, |a| a.balance);

        if let Some(stored) = self
            .engine
            .iap_grants
            .get_mut(&(realm_id.clone(), provider_tx_id.clone()))
        {
            stored.clawed_back_at = Some(now);
        }

        let mut quarantined = false;
        if auto_quarantine && let Some(ext_acc) = &grant.account_id {
            self.set_account_quarantine(ctx, realm_id, ext_acc, true);
            quarantined = true;
        }

        let tx_id = self.engine.new_tx_id(now);
        self.engine.record_event(
            realm_id,
            tx_id,
            corr,
            None,
            Some(idempotency_key),
            Some(ctx.operator_id.to_string()),
            None,
            EventSource::GmCli,
            EventType::ChargebackClawback,
            Some(ctx.reason.clone()),
            None,
            Some(json!({
                "provider_tx_id": provider_tx_id,
                "subject_id": grant.subject_id,
                "currency_id": &grant.currency_id,
                "clawed_back_amount": grant.amount,
                "resulting_balance": resulting_balance,
                "account_quarantined": quarantined,
            })),
            vec![EntityRef::new(EntityType::Account, owner_str)],
            now,
        );

        let result = ChargebackResult {
            provider_tx_id: provider_tx_id.clone(),
            tx_id,
            subject_id: grant.subject_id,
            currency_id: grant.currency_id,
            clawed_back_amount: grant.amount,
            resulting_balance,
            account_quarantined: quarantined,
        };
        self.engine
            .store_idempotency(realm_id, idempotency_key, req_hash, &result, now)?;
        Ok(result)
    }

    /// Executes a 3-mode LiveOps rollback (`DryRun`, `Strict`, or `Compensating`) of `target_tx_id`
    /// without mutating append-only ledger or event rows.
    pub fn rollback_tx(
        &mut self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        target_tx_id: TxId,
        mode: RollbackMode,
        idempotency_key: &IdempotencyKey,
    ) -> Result<RollbackReport> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "admin_rollback_tx",
            &json!({ "realm_id": realm_id, "target_tx_id": target_tx_id, "mode": mode }),
        )?;
        if mode != RollbackMode::DryRun
            && let Some(cached) = self.engine.check_idempotency::<RollbackReport>(
                realm_id,
                idempotency_key,
                &req_hash,
            )?
        {
            return Ok(cached);
        }

        let tx_events: Vec<_> = self
            .engine
            .events
            .iter()
            .filter(|e| &e.realm_id == realm_id && e.tx_id == target_tx_id)
            .cloned()
            .collect();
        if tx_events.is_empty() {
            return Err(EconomyError::NotFound {
                entity_type: "tx".to_string(),
                entity_id: target_tx_id.to_string(),
            });
        }

        // Prevent double-rollback across different idempotency keys.
        let target_str = target_tx_id.to_string();
        let already_rolled_back = self.engine.events.iter().any(|e| {
            &e.realm_id == realm_id
                && e.event_type == EventType::RollbackExecuted
                && e.state_after
                    .as_ref()
                    .and_then(|v| v.get("target_tx_id"))
                    .and_then(Value::as_str)
                    == Some(target_str.as_str())
        });
        if already_rolled_back {
            return Err(EconomyError::RollbackBlocked {
                tx_id: target_tx_id,
                reason: "transaction was already rolled back".to_string(),
            });
        }

        struct ItemMoveMeta {
            instance_id: InstanceId,
            orig_subj: Option<SubjectId>,
            expected_post_subj: Option<SubjectId>,
            orig_qty: i64,
            orig_char: Option<CharacterId>,
            orig_container: ContainerId,
        }
        let mut item_moves: Vec<ItemMoveMeta> = Vec::new();
        for ev in &tx_events {
            if ev.event_type == EventType::ItemMovedContainer
                && let (Some(before), Some(after)) = (&ev.state_before, &ev.state_after)
                && let Some(iid_str) = before.get("instance_id").and_then(Value::as_str)
                && let Ok(iid) = iid_str.parse::<InstanceId>()
            {
                item_moves.push(ItemMoveMeta {
                    instance_id: iid,
                    orig_subj: before
                        .get("owner_subject_id")
                        .and_then(Value::as_str)
                        .and_then(|s| s.parse::<SubjectId>().ok()),
                    expected_post_subj: after
                        .get("owner_subject_id")
                        .and_then(Value::as_str)
                        .and_then(|s| s.parse::<SubjectId>().ok()),
                    orig_qty: before.get("quantity").and_then(Value::as_i64).unwrap_or(0),
                    orig_char: before
                        .get("character_id")
                        .and_then(Value::as_str)
                        .and_then(|s| CharacterId::new(s).ok()),
                    orig_container: before
                        .get("container_id")
                        .and_then(Value::as_str)
                        .and_then(|s| ContainerId::new(s).ok())
                        .unwrap_or_else(|| {
                            self.engine.config.default_trade_receive_container.clone()
                        }),
                });
            } else if matches!(
                ev.event_type,
                EventType::TradeCommitted | EventType::AuctionBuyout | EventType::AuctionExpired
            ) && let Some(arr) = ev
                .state_after
                .as_ref()
                .and_then(|a| a.get("item_moves"))
                .and_then(Value::as_array)
            {
                for mv in arr {
                    if let Some(iid_str) = mv.get("instance_id").and_then(Value::as_str)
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
                            orig_qty: mv.get("quantity").and_then(Value::as_i64).unwrap_or(0),
                            orig_char: mv
                                .get("before_character_id")
                                .and_then(Value::as_str)
                                .and_then(|s| CharacterId::new(s).ok()),
                            orig_container: mv
                                .get("before_container_id")
                                .and_then(Value::as_str)
                                .and_then(|s| ContainerId::new(s).ok())
                                .unwrap_or_else(|| {
                                    self.engine.config.default_trade_receive_container.clone()
                                }),
                        });
                    }
                }
            }
        }

        let mut item_assessments = Vec::new();
        let mut returnable_items: Vec<(InstanceId, AccountId, Option<CharacterId>, ContainerId)> =
            Vec::new();
        let mut taint_candidates = Vec::new();
        let mut blocking_reasons = Vec::new();

        for m in &item_moves {
            let iid = m.instance_id;
            match self.engine.items.get(&iid) {
                None => {
                    blocking_reasons.push(format!("item {iid} was burned or merged away"));
                    item_assessments.push(RollbackItemAssessment {
                        instance_id: iid,
                        original_owner_subject: m.orig_subj,
                        current_owner_subject: None,
                        status: RollbackItemStatus::BurnedOrMissing,
                    });
                }
                Some(live) => {
                    let live_subj = self
                        .engine
                        .subjects
                        .get(&(realm_id.clone(), live.account_id.clone()))
                        .copied();
                    if live.active_lock_at(now).is_some() {
                        blocking_reasons.push(format!("item {iid} is currently locked"));
                        item_assessments.push(RollbackItemAssessment {
                            instance_id: iid,
                            original_owner_subject: m.orig_subj,
                            current_owner_subject: live_subj,
                            status: RollbackItemStatus::Locked,
                        });
                        taint_candidates.push(iid);
                    } else if live_subj != m.expected_post_subj {
                        blocking_reasons
                            .push(format!("item {iid} moved downstream to a third party"));
                        item_assessments.push(RollbackItemAssessment {
                            instance_id: iid,
                            original_owner_subject: m.orig_subj,
                            current_owner_subject: live_subj,
                            status: RollbackItemStatus::MovedDownstream,
                        });
                        taint_candidates.push(iid);
                    } else if live.quantity != m.orig_qty {
                        blocking_reasons
                            .push(format!("item {iid} stack quantity changed downstream"));
                        item_assessments.push(RollbackItemAssessment {
                            instance_id: iid,
                            original_owner_subject: m.orig_subj,
                            current_owner_subject: live_subj,
                            status: RollbackItemStatus::QuantityModified,
                        });
                        taint_candidates.push(iid);
                    } else if let Some(orig_acc) = m
                        .orig_subj
                        .and_then(|sid| self.engine.subject_identities.get(&sid))
                        .and_then(|id| id.external_account_id.clone())
                    {
                        returnable_items.push((
                            iid,
                            orig_acc,
                            m.orig_char.clone(),
                            m.orig_container.clone(),
                        ));
                        item_assessments.push(RollbackItemAssessment {
                            instance_id: iid,
                            original_owner_subject: m.orig_subj,
                            current_owner_subject: live_subj,
                            status: RollbackItemStatus::CleanReturnable,
                        });
                    } else {
                        blocking_reasons.push(format!(
                            "original owner for item {iid} was anonymized or missing"
                        ));
                        item_assessments.push(RollbackItemAssessment {
                            instance_id: iid,
                            original_owner_subject: m.orig_subj,
                            current_owner_subject: live_subj,
                            status: RollbackItemStatus::MovedDownstream,
                        });
                        taint_candidates.push(iid);
                    }
                }
            }
        }

        // Collect currency reversals across TradeCommitted, AuctionBuyout/AuctionExpired, and CurrencyTransferred.
        let mut raw_reversals: Vec<(CurrencyId, String, i64)> = Vec::new();
        let mut listings_to_clear_payout: Vec<ListingId> = Vec::new();
        let mut handled_structured_currency = false;

        for ev in &tx_events {
            if ev.event_type == EventType::TradeCommitted
                && let Some(arr) = ev
                    .state_after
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
                        raw_reversals.push((cur_id.clone(), to_k.to_string(), -amt));
                        raw_reversals.push((cur_id, from_k.to_string(), amt));
                    }
                }
            } else if matches!(
                ev.event_type,
                EventType::AuctionBuyout | EventType::AuctionExpired
            ) && let Some(after) = &ev.state_after
                && let Some(c_str) = after.get("currency_id").and_then(Value::as_str)
                && let Ok(cur_id) = CurrencyId::new(c_str)
                && let Some(buyer_legs) = after.get("buyer_payment_legs").and_then(Value::as_array)
            {
                handled_structured_currency = true;
                let lid_opt = after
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
                        raw_reversals.push((cur_id.clone(), k.to_string(), amt));
                    }
                }
                let tax_burned = after.get("tax_burned").and_then(Value::as_i64).unwrap_or(0);
                if tax_burned > 0
                    && let Some(tk) = after.get("tax_sink_key").and_then(Value::as_str)
                {
                    raw_reversals.push((cur_id.clone(), tk.to_string(), -tax_burned));
                }
                let seller_net = after
                    .get("seller_net_payout")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                if seller_net > 0 {
                    let live_held = lid_opt
                        .and_then(|lid| self.engine.auctions.get(&lid))
                        .is_some_and(|l| l.payout_status == PayoutStatus::Held);
                    if live_held
                        && let Some(lid) = lid_opt
                        && let Some(pk) = after.get("payout_escrow_key").and_then(Value::as_str)
                    {
                        raw_reversals.push((cur_id.clone(), pk.to_string(), -seller_net));
                        listings_to_clear_payout.push(lid);
                    } else if let Some(s_legs) =
                        after.get("seller_payout_legs").and_then(Value::as_array)
                    {
                        for leg in s_legs {
                            if let (Some(k), Some(amt)) = (
                                leg.get("account_key").and_then(Value::as_str),
                                leg.get("amount").and_then(Value::as_i64),
                            ) && amt > 0
                            {
                                raw_reversals.push((cur_id.clone(), k.to_string(), -amt));
                            }
                        }
                    }
                }
            }
        }

        if !handled_structured_currency {
            for ev in &tx_events {
                if let Some(after) = &ev.state_after
                    && let Some(cur_str) = after.get("currency_id").and_then(Value::as_str)
                    && let Ok(cur_id) = CurrencyId::new(cur_str)
                    && let Some(arr) = after.get("postings").and_then(Value::as_array)
                {
                    for leg_val in arr {
                        if let Ok(leg) = serde_json::from_value::<CurrencyPosting>(leg_val.clone())
                        {
                            raw_reversals.push((cur_id.clone(), leg.account_key, -leg.delta));
                        }
                    }
                }
            }
        }

        let mut net_rev_by_key: BTreeMap<String, i64> = BTreeMap::new();
        for (_, key, rev) in &raw_reversals {
            *net_rev_by_key.entry(key.clone()).or_insert(0) += *rev;
        }

        let mut currency_reversals = Vec::new();
        let mut postings_by_currency: BTreeMap<CurrencyId, Vec<CurrencyPosting>> = BTreeMap::new();
        for (cur_id, key, rev) in raw_reversals {
            let net_rev = net_rev_by_key.get(&key).copied().unwrap_or(rev);
            let would_go_neg = self
                .engine
                .currency_accounts
                .get(&key)
                .is_some_and(|a| !a.allow_negative && (a.balance + net_rev) < 0);
            if would_go_neg {
                blocking_reasons.push(format!(
                    "reversing {net_rev} on `{key}` would create negative balance"
                ));
            }
            currency_reversals.push(RollbackCurrencyDelta {
                account_key: key.clone(),
                currency_id: cur_id.clone(),
                reversal_delta: rev,
                would_go_negative: would_go_neg,
            });
            postings_by_currency
                .entry(cur_id)
                .or_default()
                .push(CurrencyPosting {
                    account_key: key,
                    delta: rev,
                });
        }

        if mode == RollbackMode::DryRun {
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
            return Err(EconomyError::RollbackBlocked {
                tx_id: target_tx_id,
                reason: blocking_reasons.join("; "),
            });
        }

        // Execute Strict or Compensating rollback!
        let rollback_tx_id = self.engine.new_tx_id(now);
        if mode == RollbackMode::Compensating {
            for delta in &currency_reversals {
                if delta.would_go_negative
                    && let Some(acc) = self.engine.currency_accounts.get_mut(&delta.account_key)
                {
                    acc.allow_negative = true;
                }
            }
        }
        for (cur_id, postings) in &postings_by_currency {
            if postings.len() >= 2 {
                self.engine.apply_postings(realm_id, cur_id, postings)?;
            }
        }
        for lid in listings_to_clear_payout {
            if let Some(l) = self.engine.auctions.get_mut(&lid) {
                l.payout_status = PayoutStatus::None;
                l.payout_hold_until = None;
                l.payout_amount = 0;
                l.payout_escrow_legs.clear();
                l.version += 1;
            }
        }

        let mut entity_refs = vec![EntityRef::new(
            EntityType::Account,
            ctx.operator_id.to_string(),
        )];
        for (iid, orig_acc, orig_char, orig_container) in returnable_items {
            if let Some(item) = self.engine.items.get_mut(&iid) {
                item.account_id = orig_acc;
                item.character_id = orig_char;
                item.container_id = orig_container;
                item.version += 1;
            }
            entity_refs.push(EntityRef::new(EntityType::Item, iid.to_string()));
        }

        let mut tainted_items = Vec::new();
        if mode == RollbackMode::Compensating {
            for iid in taint_candidates {
                if let Some(item) = self.engine.items.get_mut(&iid) {
                    item.metadata = apply_merge_patch(
                        &item.metadata,
                        &json!({ "tainted": true, "tainted_by_tx": target_tx_id }),
                    );
                    item.version += 1;
                    tainted_items.push(iid);
                    entity_refs.push(EntityRef::new(EntityType::Item, iid.to_string()));
                }
            }
        }

        self.engine.record_event(
            realm_id,
            rollback_tx_id,
            corr,
            None,
            Some(idempotency_key),
            Some(ctx.operator_id.to_string()),
            None,
            EventSource::GmCli,
            EventType::RollbackExecuted,
            Some(ctx.reason.clone()),
            None,
            Some(json!({
                "target_tx_id": target_tx_id,
                "mode": mode,
                "tainted_items": &tainted_items,
                "currency_reversals": &currency_reversals,
            })),
            entity_refs,
            now,
        );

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
            .store_idempotency(realm_id, idempotency_key, req_hash, &report, now)?;
        Ok(report)
    }

    /// Places a newly sold or active listing's seller payout into delayed payout hold (used by risk engine).
    pub fn set_auction_payout_hold(
        &mut self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        listing_id: ListingId,
        hold_until: DateTime<Utc>,
    ) -> Result<AuctionListing> {
        let now = self.engine.clock.now();
        let listing = self
            .engine
            .auctions
            .get_mut(&listing_id)
            .filter(|l| &l.realm_id == realm_id)
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "listing".to_string(),
                entity_id: listing_id.to_string(),
            })?;
        listing.payout_hold_until = Some(hold_until);
        listing.version += 1;
        let cloned = listing.clone();
        let tx_id = self.engine.new_tx_id(now);
        let corr = self.engine.new_correlation_id(now);
        self.engine.record_event(
            realm_id,
            tx_id,
            corr,
            None,
            None,
            Some(ctx.operator_id.to_string()),
            None,
            EventSource::RiskEngine,
            EventType::AuctionPayoutHeld,
            Some(ctx.reason.clone()),
            None,
            Some(json!({ "listing_id": listing_id, "payout_hold_until": hold_until })),
            vec![EntityRef::new(EntityType::Listing, listing_id.to_string())],
            now,
        );
        Ok(cloned)
    }
}

impl MemorySweeperOps<'_> {
    /// Settles up to `batch_size` expired active auctions: sells to highest bidder if present
    /// (honoring any configured `payout_hold_until`), or unlocks item & forfeits deposit if no bids.
    pub fn sweep_expired_auctions(&mut self, batch_size: usize) -> Result<usize> {
        let now = self.engine.clock.now();
        let expired: Vec<AuctionListing> = self
            .engine
            .auctions
            .values()
            .filter(|l| l.status == AuctionStatus::Active && l.expires_at <= now)
            .take(batch_size)
            .cloned()
            .collect();

        let count = expired.len();
        for mut listing in expired {
            let tx_id = self.engine.new_tx_id(now);
            let corr = self.engine.new_correlation_id(now);

            if let (Some(winner), Some(winning_bid)) = (
                listing.highest_bidder_account_id.clone(),
                listing.highest_bid,
            ) {
                let bid_key = escrow_auction_bid_account_key(
                    &listing.realm_id,
                    listing.listing_id,
                    &listing.currency_id,
                );
                let recv = listing
                    .highest_bidder_receive_container
                    .clone()
                    .unwrap_or_else(|| self.engine.config.default_trade_receive_container.clone());
                let hold = listing.payout_hold_until;
                self.engine.settle_sold_auction(
                    listing.listing_id,
                    &winner,
                    listing.highest_bidder_character_id.clone(),
                    recv,
                    winning_bid,
                    listing.bid_escrow_legs.clone(),
                    bid_key,
                    EventType::AuctionExpired,
                    EventSource::ExpirySweeper,
                    None,
                    hold,
                    tx_id,
                    corr,
                    now,
                )?;
            } else {
                // Zero bids: unlock item back to seller and forfeit posting deposit.
                if listing.listing_deposit > 0 {
                    let dep_key = escrow_auction_deposit_account_key(
                        &listing.realm_id,
                        listing.listing_id,
                        &listing.currency_id,
                    );
                    let sink_key = system_sink_stripe(
                        &listing.realm_id,
                        "auction_deposit_forfeit",
                        &listing.currency_id,
                        self.engine.next_seq(),
                    );
                    let system_owner = AccountId::new("system")?;
                    self.engine.ensure_currency_account(
                        sink_key.clone(),
                        &listing.realm_id,
                        &system_owner,
                        None,
                        &listing.currency_id,
                        CurrencyBucket::Free,
                        None,
                        true,
                    );
                    let postings = vec![
                        CurrencyPosting {
                            account_key: dep_key,
                            delta: -listing.listing_deposit,
                        },
                        CurrencyPosting {
                            account_key: sink_key,
                            delta: listing.listing_deposit,
                        },
                    ];
                    self.engine.apply_postings(
                        &listing.realm_id,
                        &listing.currency_id,
                        &postings,
                    )?;
                    listing.deposit_escrow_legs.clear();
                }

                if let Some(item) = self.engine.items.get_mut(&listing.instance_id) {
                    item.lock = None;
                    item.version += 1;
                }
                listing.status = AuctionStatus::Expired;
                listing.closed_at = Some(now);
                listing.version += 1;
                self.engine
                    .auctions
                    .insert(listing.listing_id, listing.clone());

                let seller_subj =
                    self.engine
                        .ensure_subject(&listing.realm_id, &listing.seller_account_id, now);
                self.engine.record_event(
                    &listing.realm_id,
                    tx_id,
                    corr,
                    None,
                    None,
                    None,
                    None,
                    EventSource::ExpirySweeper,
                    EventType::AuctionExpired,
                    Some("no_bids".to_string()),
                    None,
                    Some(auction_event_snapshot(&listing, seller_subj, None)),
                    vec![
                        EntityRef::new(EntityType::Listing, listing.listing_id.to_string()),
                        EntityRef::new(EntityType::Item, listing.instance_id.to_string()),
                        EntityRef::new(EntityType::Account, seller_subj.to_string()),
                    ],
                    now,
                );
            }
        }
        Ok(count)
    }

    /// Releases up to `batch_size` delayed auction payouts whose `payout_hold_until <= now`.
    pub fn sweep_due_auction_payouts(&mut self, batch_size: usize) -> Result<usize> {
        let now = self.engine.clock.now();
        let due: Vec<AuctionListing> = self
            .engine
            .auctions
            .values()
            .filter(|l| {
                l.status == AuctionStatus::Sold
                    && l.payout_status == PayoutStatus::Held
                    && l.payout_hold_until.is_some_and(|t| t <= now)
            })
            .take(batch_size)
            .cloned()
            .collect();

        let count = due.len();
        for mut listing in due {
            let seller_subj =
                self.engine
                    .ensure_subject(&listing.realm_id, &listing.seller_account_id, now);
            let seller_owner_str = seller_subj.to_string();
            let seller_owner_id = AccountId::new(seller_owner_str.clone())?;
            let payout_key = escrow_auction_payout_account_key(
                &listing.realm_id,
                listing.listing_id,
                &listing.currency_id,
            );
            let mut postings = vec![CurrencyPosting {
                account_key: payout_key,
                delta: -listing.payout_amount,
            }];
            for leg in &listing.payout_escrow_legs {
                let target_key = player_currency_account_key(
                    &listing.realm_id,
                    &seller_owner_str,
                    listing.seller_character_id.as_ref(),
                    &listing.currency_id,
                    leg.bucket,
                    leg.expires_at,
                );
                self.engine.ensure_currency_account(
                    target_key.clone(),
                    &listing.realm_id,
                    &seller_owner_id,
                    listing.seller_character_id.clone(),
                    &listing.currency_id,
                    leg.bucket,
                    leg.expires_at,
                    false,
                );
                postings.push(CurrencyPosting {
                    account_key: target_key,
                    delta: leg.amount,
                });
            }
            self.engine
                .apply_postings(&listing.realm_id, &listing.currency_id, &postings)?;

            listing.payout_status = PayoutStatus::Settled;
            listing.payout_escrow_legs.clear();
            listing.version += 1;
            self.engine
                .auctions
                .insert(listing.listing_id, listing.clone());

            let tx_id = self.engine.new_tx_id(now);
            let corr = self.engine.new_correlation_id(now);
            self.engine.record_event(
                &listing.realm_id,
                tx_id,
                corr,
                None,
                None,
                Some(seller_owner_str.clone()),
                listing.seller_character_id.clone(),
                EventSource::ExpirySweeper,
                EventType::AuctionPayoutSettled,
                None,
                None,
                Some(json!({
                    "listing_id": listing.listing_id,
                    "seller_subject_id": seller_subj,
                    "payout_amount": listing.payout_amount,
                })),
                vec![
                    EntityRef::new(EntityType::Listing, listing.listing_id.to_string()),
                    EntityRef::new(EntityType::Account, seller_owner_str),
                ],
                now,
            );
        }
        Ok(count)
    }
}

impl MemoryDebugOps<'_> {
    /// Complete chronological timeline of an auction listing interleaving committed & rejected attempts.
    pub fn debug_listing(
        &self,
        realm_id: &RealmId,
        listing_id: ListingId,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<CursorPage<TimelineEntry>> {
        self.timeline_for(
            realm_id,
            EntityType::Listing,
            &listing_id.to_string(),
            None,
            None,
            cursor,
            limit,
        )
    }
}
