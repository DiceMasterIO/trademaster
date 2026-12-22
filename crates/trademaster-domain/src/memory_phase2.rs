//! Phase 2 (`v0.5`) extensions for [`MemoryEngine`]: atomic crafting, escrow-backed
//! auction house (soft close, deposits, tax sinks, delayed payout holds, CQRS search),
//! 3-mode LiveOps rollbacks, and IAP chargeback clawbacks.

use super::{
    CurrencyTransferResult, MemoryAdminOps, MemoryDebugOps, MemoryEngine, MemoryPlayerOps,
    MemorySweeperOps,
};
use crate::auction::{
    AuctionBidResult, AuctionListing, AuctionSearchFilter, AuctionSearchRow,
    AuctionSettlementResult, AuctionStatus, OrderBookSnapshot, PayoutStatus, PostAuctionRequest,
    assess_payout_hold, unit_price,
};
use crate::clock::saturating_deadline;
use crate::crafting::{CraftRequest, CraftResult, plan_multi_stack_consumption};
use crate::error::{EconomyError, Result};
use crate::events::{
    CraftConsumedItem, CraftEventSnapshot, CraftFeePostings, CursorPage, EntityRef, EntityType,
    EventSource, EventType, ItemSnapshot, TimelineEntry, auction_event_snapshot,
    item_event_snapshot,
};
use crate::ids::{
    AccountId, CharacterId, ContainerId, CorrelationId, CurrencyId, IdempotencyKey, InstanceId,
    ListingId, LockRef, ProviderTxId, RealmId, SubjectId, TxId,
};
use crate::liveops::{
    AccountAmount, ChargebackResult, CraftInputRestore, ItemFate, ItemHistoryEvent,
    RollbackBalanceCheck, RollbackItemAssessment, RollbackItemReturn, RollbackItemStatus,
    RollbackLeg, RollbackMode, RollbackPlan, RollbackReport, RollbackSale, SalePayoutState,
    assess_consumed_item, assess_created_item, assess_returned_item, check_rollback_balances,
    describe_rollback_obstacle, expired_credit_warnings, redirect_promo_legs,
};
use crate::prepare::{PreparedAuctionBuyoutToken, PreparedCraftToken, canonical_request_hash};
use crate::trade::EscrowCurrencyLeg;
use crate::types::{
    AdminContext, CurrencyAccount, CurrencyBucket, CurrencyPosting, ItemInstance, ItemLock,
    LockKind, SpendPriority, account_key_expiry, apply_merge_patch, checked_add_i64,
    escrow_auction_bid_account_key, escrow_auction_deposit_account_key,
    escrow_auction_payout_account_key, plan_spend_split, plan_spend_split_outliving,
    player_currency_account_key, proceeds_expiry, system_sink_stripe, validate_leaves_account,
    validate_new_or_growing_stack,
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

    /// Moves the deadline of every listing that was live at `paused_at` by the pause length.
    pub(super) fn extend_auctions_after_pause(
        &mut self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        paused_at: DateTime<Utc>,
        tx_id: TxId,
        corr: CorrelationId,
        now: DateTime<Utc>,
    ) {
        let ids: Vec<ListingId> = self
            .auctions
            .values()
            .filter(|l| &l.realm_id == realm_id && l.status == AuctionStatus::Active)
            .map(|l| l.listing_id)
            .collect();
        for listing_id in ids {
            let Some(mut listing) = self.auctions.get(&listing_id).cloned() else {
                continue;
            };
            let previous = listing.expires_at;
            let legs = |l: &AuctionListing| -> Vec<EscrowCurrencyLeg> {
                (l.bid_escrow_legs.iter().chain(&l.deposit_escrow_legs))
                    .cloned()
                    .collect()
            };
            let legs_before = legs(&listing);
            let extended = listing.extend_for_pause(paused_at, now);
            for (before, after) in legs_before.iter().zip(legs(&listing)) {
                self.ensure_renewed_bucket(&before.source_account_key, &after.source_account_key);
            }
            let deadline = listing.expires_at;
            self.auctions.insert(listing_id, listing);
            if !extended {
                continue;
            }
            self.record_event(
                realm_id,
                tx_id,
                corr,
                None,
                None,
                Some(ctx.operator_id.to_string()),
                None,
                EventSource::GmCli,
                EventType::AuctionSoftCloseExtended,
                Some("auctions_resumed".to_string()),
                Some(json!({ "expires_at": previous })),
                Some(json!({ "expires_at": deadline })),
                vec![EntityRef::new(EntityType::Listing, listing_id.to_string())],
                now,
            );
        }
    }

    fn auctions_paused(&self, realm_id: &RealmId) -> bool {
        self.breakers
            .get(realm_id)
            .is_some_and(|b| b.auctions_paused_reason.is_some())
    }

    /// Summarizes what `buyer` could have bought instead of `listing` at its sale price.
    fn order_book_at_sale(
        &self,
        listing: &AuctionListing,
        buyer: &AccountId,
        sale_unit_price: i64,
        now: DateTime<Utc>,
    ) -> OrderBookSnapshot {
        let alternatives = self
            .auctions
            .values()
            .filter(|l| l.is_alternative_to(listing, buyer, now))
            .filter_map(|l| {
                l.buyout_price
                    .map(|price| (&l.seller_account_id, unit_price(price, l.quantity)))
            });
        OrderBookSnapshot::new(sale_unit_price, alternatives)
    }

    /// Credits `legs` to the seller of `listing`, see [`proceeds_expiry`]. Creates the target accounts and returns what each is owed.
    fn seller_credits(
        &mut self,
        listing: &AuctionListing,
        seller_owner_id: &AccountId,
        legs: &[EscrowCurrencyLeg],
        now: DateTime<Utc>,
    ) -> Vec<AccountAmount> {
        let times = listing.settlement_times(now);
        legs.iter()
            .map(|leg| {
                let bucket = leg.bucket;
                let expires_at = proceeds_expiry(leg.expires_at, &times);
                let account_key = player_currency_account_key(
                    &listing.realm_id,
                    seller_owner_id.as_str(),
                    listing.seller_character_id.as_ref(),
                    &listing.currency_id,
                    bucket,
                    expires_at,
                );
                self.ensure_currency_account(
                    account_key.clone(),
                    &listing.realm_id,
                    seller_owner_id,
                    listing.seller_character_id.clone(),
                    &listing.currency_id,
                    bucket,
                    expires_at,
                    false,
                );
                AccountAmount {
                    account_key,
                    amount: leg.amount,
                }
            })
            .collect()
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

        let seller_payout_legs = self.seller_credits(&listing, &seller_owner_id, &seller_legs, now);
        let buyer_payment_legs: Vec<Value> = payment_legs
            .iter()
            .map(|leg| {
                json!({
                    "account_key": &leg.source_account_key,
                    "amount": leg.amount,
                })
            })
            .collect();

        let appraised_value = item.metadata.get("appraised_value").and_then(Value::as_i64);
        let sale_unit_price = unit_price(sale_price, listing.quantity);
        let book = self.order_book_at_sale(&listing, buyer_account, sale_unit_price, now);
        let screening = self.config.payout_screening;
        let order_book_skip = screening.is_order_book_skip(sale_unit_price, &book, appraised_value);
        let (payout_hold_until, payout_hold_reasons) = assess_payout_hold(
            now,
            payout_hold_until,
            self.config.auction_payout_review_window,
            &screening,
            order_book_skip,
        )
        .filter(|_| seller_net > 0)
        .map_or((None, Vec::new()), |(until, reasons)| {
            (Some(until), reasons)
        });

        // Credit seller net payout immediately or place into delayed payout hold escrow.
        let payout_held = payout_hold_until.is_some();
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
                postings.extend(seller_payout_legs.iter().map(|leg| CurrencyPosting {
                    account_key: leg.account_key.clone(),
                    delta: leg.amount,
                }));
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
            let refund = (listing.deposit_escrow_legs.iter())
                .map(|leg| CurrencyPosting {
                    account_key: leg.source_account_key.clone(),
                    delta: leg.amount,
                })
                .collect();
            postings.append(&mut self.redirect_refunds(refund));
            listing.deposit_escrow_legs.clear();
        }

        self.apply_postings(&listing.realm_id, &listing.currency_id, &postings)?;

        // Capture pre-sale ownership/container metadata before delivering item to buyer.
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
            "before_binding_policy": item.binding_policy,
            "before_version": item.version,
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
                "payout_hold_reasons": &payout_hold_reasons,
                "order_book_skip": order_book_skip,
                "min_active_market_price": book.lowest_unit_price,
                "cheaper_active_count": book.cheaper_listings,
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
            payout_hold_reasons,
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
        self.craft_inner(request, None, idempotency_key)
    }

    fn craft_inner(
        &mut self,
        request: &CraftRequest,
        expected_versions: Option<&BTreeMap<InstanceId, i64>>,
        idempotency_key: &IdempotencyKey,
    ) -> Result<CraftResult> {
        request.validate_output_metadata()?;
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
        request.validate()?;

        let sp = self.engine.begin();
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

            for (&iid, &expected) in expected_versions.into_iter().flatten() {
                let item = self
                    .engine
                    .items
                    .get(&iid)
                    .filter(|i| i.realm_id == request.realm_id)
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
            let mut fee_postings = Vec::with_capacity(planned_fees.len());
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
                all_postings.extend(postings.iter().cloned());
                fee_postings.push(CraftFeePostings {
                    currency_id: cur_id,
                    postings,
                });
            }

            let mut entity_refs = vec![EntityRef::new(EntityType::Account, owner_str.clone())];
            let mut consumed_items = Vec::with_capacity(consumption_plans.len());
            for plan in &consumption_plans {
                entity_refs.push(EntityRef::new(
                    EntityType::Item,
                    plan.instance_id.to_string(),
                ));
                if let Some(orig) = self.engine.items.get(&plan.instance_id).cloned() {
                    self.engine
                        .emit_lazy_unlock_if_expired(&orig, subj, tx_id, corr, now);
                    consumed_items.push(CraftConsumedItem {
                        item: ItemSnapshot::new(&orig, subj),
                        consumed_quantity: plan.consume_qty,
                        remaining_quantity: plan.remaining_qty,
                    });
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
                Some(state_after),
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

        let res = self
            .engine
            .seal(sp, res, &request.realm_id, idempotency_key, req_hash, now);
        if let Err(err) = &res {
            self.engine.record_rejection(
                &request.realm_id,
                corr,
                Some(idempotency_key),
                Some(&request.account_id),
                Some(EntityType::Account),
                Some(request.account_id.to_string()),
                "craft",
                err,
                now,
            );
        }
        res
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
        let mut token = PreparedCraftToken {
            token_id: self.engine.new_prepared_token_id(now),
            request,
            item_versions: versions,
            issued_at: now,
            expires_at: saturating_deadline(now, self.engine.config.prepared_token_ttl),
            signature: String::new(),
        };
        self.engine.signer.sign(&mut token)?;
        Ok(token)
    }

    /// Re-verifies every item version in `token` and atomically executes the craft.
    pub fn commit_prepared_craft(
        &mut self,
        token: &PreparedCraftToken,
        idempotency_key: &IdempotencyKey,
    ) -> Result<CraftResult> {
        token.request.validate_output_metadata()?;
        self.engine.signer.verify(token)?;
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
        self.once_per_token(token.token_id, token.expires_at, |this| {
            this.craft_inner(&token.request, Some(&token.item_versions), idempotency_key)
        })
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

        let sp = self.engine.begin();
        let res = (|| -> Result<AuctionListing> {
            let bucket_tag =
                request.validate_with_max_duration(now, self.engine.config.max_auction_duration)?;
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
            validate_leaves_account(&item, rule)?;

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
                let planned = plan_spend_split_outliving(
                    &seller_accts,
                    &request.seller_account_id,
                    &request.currency_id,
                    request.listing_deposit,
                    request.deposit_spend_priority,
                    now,
                    Some(request.expires_at),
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
                escrow_due_at: None,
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

        let res = self
            .engine
            .seal(sp, res, &request.realm_id, idempotency_key, req_hash, now);
        if let Err(err) = &res {
            self.engine.record_rejection(
                &request.realm_id,
                corr,
                Some(idempotency_key),
                Some(&request.seller_account_id),
                Some(EntityType::Item),
                Some(request.instance_id.to_string()),
                "create_auction",
                err,
                now,
            );
        }
        res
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

        let sp = self.engine.begin();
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
            let mut refund = self.engine.redirect_refunds(
                (prev_legs.iter())
                    .map(|leg| CurrencyPosting {
                        account_key: leg.source_account_key.clone(),
                        delta: leg.amount,
                    })
                    .collect(),
            );
            let mut refund_credit_map: BTreeMap<String, i64> = BTreeMap::new();
            for credit in &refund {
                *refund_credit_map
                    .entry(credit.account_key.clone())
                    .or_insert(0) += credit.delta;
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

            let planned = plan_spend_split_outliving(
                &bidder_accts,
                bidder_account,
                &listing.currency_id,
                bid_amount,
                priority,
                now,
                Some(listing.bid_money_must_outlive(now)),
            )?;

            let mut postings = Vec::new();
            if prev_bid_amt > 0 {
                postings.push(CurrencyPosting {
                    account_key: bid_key.clone(),
                    delta: -prev_bid_amt,
                });
                postings.append(&mut refund);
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

        let res = self
            .engine
            .seal(sp, res, realm_id, idempotency_key, req_hash, now);
        if let Err(err) = &res {
            self.engine.record_rejection(
                realm_id,
                corr,
                Some(idempotency_key),
                Some(bidder_account),
                Some(EntityType::Listing),
                Some(listing_id.to_string()),
                "place_bid",
                err,
                now,
            );
        }
        res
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
        self.buyout_inner(
            realm_id,
            listing_id,
            buyer_account,
            buyer_character,
            receive_container,
            priority,
            None,
            idempotency_key,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn buyout_inner(
        &mut self,
        realm_id: &RealmId,
        listing_id: ListingId,
        buyer_account: &AccountId,
        buyer_character: Option<CharacterId>,
        receive_container: ContainerId,
        priority: SpendPriority,
        prepared: Option<&PreparedAuctionBuyoutToken>,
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

        let sp = self.engine.begin();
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
            let action = match prepared {
                Some(_) => "commit_prepared_auction_buyout",
                None => "buyout_auction",
            };
            listing.ensure_active_and_live(now, action)?;
            breakers.ensure_template_not_frozen(&listing.template_id)?;

            if &listing.seller_account_id == buyer_account {
                return Err(EconomyError::InvalidInput {
                    field: "buyer_account".to_string(),
                    reason: "seller cannot buy out their own listing".to_string(),
                });
            }
            if let Some(token) = prepared
                && listing.version != token.expected_listing_version
            {
                return Err(EconomyError::StaleVersion {
                    entity_id: listing_id.to_string(),
                    expected: token.expected_listing_version,
                    actual: listing.version,
                });
            }
            let buyout_price = listing.buyout_price_against_standing_bid()?;
            if let Some(token) = prepared {
                if buyout_price != token.expected_buyout_price {
                    return Err(EconomyError::InvalidInput {
                        field: "token".to_string(),
                        reason: "buyout price changed since the token was prepared".to_string(),
                    });
                }
                let item = self.engine.items.get(&listing.instance_id).ok_or_else(|| {
                    EconomyError::NotFound {
                        entity_type: "item".to_string(),
                        entity_id: listing.instance_id.to_string(),
                    }
                })?;
                if item.version != token.expected_item_version {
                    return Err(EconomyError::StaleVersion {
                        entity_id: item.instance_id.to_string(),
                        expected: token.expected_item_version,
                        actual: item.version,
                    });
                }
            }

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
                let refund_postings = self.engine.redirect_refunds(refund_postings);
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

        let res = self
            .engine
            .seal(sp, res, realm_id, idempotency_key, req_hash, now);
        if let Err(err) = &res {
            self.engine.record_rejection(
                realm_id,
                corr,
                Some(idempotency_key),
                Some(buyer_account),
                Some(EntityType::Listing),
                Some(listing_id.to_string()),
                "buyout_auction",
                err,
                now,
            );
        }
        res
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
        let expected_buyout_price = listing.buyout_price_against_standing_bid()?;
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
        let mut token = PreparedAuctionBuyoutToken {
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
            expires_at: saturating_deadline(now, self.engine.config.prepared_token_ttl),
            signature: String::new(),
        };
        self.engine.signer.sign(&mut token)?;
        Ok(token)
    }

    /// Re-verifies listing & item versions in `token` and executes instant buyout atomically.
    pub fn commit_prepared_auction_buyout(
        &mut self,
        token: &PreparedAuctionBuyoutToken,
        priority: SpendPriority,
        idempotency_key: &IdempotencyKey,
    ) -> Result<AuctionSettlementResult> {
        self.engine.signer.verify(token)?;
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
        self.once_per_token(token.token_id, token.expires_at, |this| {
            this.buyout_inner(
                &token.realm_id,
                token.listing_id,
                &token.buyer_account_id,
                token.buyer_character_id.clone(),
                token.receive_container.clone(),
                priority,
                Some(token),
                idempotency_key,
            )
        })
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

        let sp = self.engine.begin();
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

        let res = self
            .engine
            .seal(sp, res, realm_id, idempotency_key, req_hash, now);
        if let Err(err) = &res {
            self.engine.record_rejection(
                realm_id,
                corr,
                Some(idempotency_key),
                Some(seller_account),
                Some(EntityType::Listing),
                Some(listing_id.to_string()),
                "cancel_auction",
                err,
                now,
            );
        }
        res
    }

    /// CQRS search query over active, non-expired auction listings, in
    /// [`AuctionSearchCursor`](crate::auction::AuctionSearchCursor) order.
    pub fn search_auctions(&self, filter: &AuctionSearchFilter) -> Vec<AuctionSearchRow> {
        let now = self.engine.clock.now();
        if filter.validate().is_err() {
            return Vec::new();
        }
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
        if let Some(after) = filter.after {
            rows.retain(|r| r.cursor() > after);
        }
        rows.sort_by_key(AuctionSearchRow::cursor);
        rows.truncate(filter.effective_limit());
        rows
    }
}

impl MemoryAdminOps<'_> {
    /// Grants currency linked to an external IAP `provider_tx_id` (enabling chargeback clawbacks).
    ///
    /// Each provider transaction is granted once: another idempotency key for the same
    /// `provider_tx_id` fails with `IdempotencyConflict`.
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
        let req_hash = canonical_request_hash(
            "admin_grant_currency_with_provider",
            &json!({
                "realm_id": realm_id, "provider_tx_id": &provider_tx_id, "account_id": account_id,
                "character_id": &character_id, "currency_id": currency_id, "bucket": bucket,
                "expires_at": expires_at, "amount": amount
            }),
        )?;
        self.grant_currency_inner(
            ctx,
            realm_id,
            Some(&provider_tx_id),
            account_id,
            character_id,
            currency_id,
            bucket,
            expires_at,
            amount,
            idempotency_key,
            req_hash,
        )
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

        let sp = self.engine.begin();
        let res = (|| -> Result<ChargebackResult> {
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

            let mut buckets = self.engine.promo_buckets([player_key.as_str()]);
            let mut postings = buckets.collect(&player_key, grant.amount, now);
            self.engine.remember_origins(buckets.take_replaced());
            postings.push(CurrencyPosting {
                account_key: sink_key,
                delta: grant.amount,
            });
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
                    "postings": &postings,
                })),
                vec![EntityRef::new(EntityType::Account, owner_str)],
                now,
            );

            Ok(ChargebackResult {
                provider_tx_id: provider_tx_id.clone(),
                tx_id,
                subject_id: grant.subject_id,
                currency_id: grant.currency_id,
                clawed_back_amount: grant.amount,
                resulting_balance,
                account_quarantined: quarantined,
                postings,
            })
        })();
        self.engine
            .seal(sp, res, realm_id, idempotency_key, req_hash, now)
    }

    /// Executes a 3-mode LiveOps rollback (`DryRun`, `Strict`, or `Compensating`) of `target_tx_id`
    /// without mutating append-only ledger or event rows.
    ///
    /// Only transactions whose events are all classified as reversible or companion by
    /// [`EventType::rollback_support`] can be rolled back, and each only once. `DryRun` reports
    /// every obstacle instead of failing. A rolled-back provider grant counts as clawed back.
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
        let assessment = self.engine.assess_rollback(realm_id, target_tx_id, now)?;
        if mode == RollbackMode::DryRun {
            return Ok(assessment.into_report(target_tx_id, mode));
        }

        let sp = self.engine.begin();
        let res = self.engine.execute_rollback(
            ctx,
            realm_id,
            target_tx_id,
            mode,
            idempotency_key,
            assessment,
            corr,
            now,
        );
        self.engine
            .seal(sp, res, realm_id, idempotency_key, req_hash, now)
    }

    /// Sets the release time of a listing's seller payout to exactly `hold_until`, earlier or
    /// later than before. A time in the past releases a held payout at the next sweep.
    ///
    /// Fails with `InvalidAuctionState` once the payout was paid out or the listing closed
    /// without a sale, since a hold could no longer take effect.
    pub fn set_auction_payout_hold(
        &mut self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        listing_id: ListingId,
        hold_until: DateTime<Utc>,
    ) -> Result<AuctionListing> {
        self.change_payout_hold(ctx, realm_id, listing_id, hold_until, EventSource::GmCli)
    }

    /// Holds a listing's seller payout until at least `hold_until`, never shortening a hold.
    ///
    /// For automated risk mitigation, so a rule cannot undo a longer hold set by an operator.
    /// Fails under the same conditions as [`Self::set_auction_payout_hold`].
    pub fn extend_auction_payout_hold(
        &mut self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        listing_id: ListingId,
        hold_until: DateTime<Utc>,
    ) -> Result<AuctionListing> {
        let listing = self.engine.realm_listing(realm_id, listing_id)?;
        listing.ensure_payout_holdable("extend_payout_hold")?;
        if listing.payout_hold_until.is_some_and(|t| t >= hold_until) {
            return Ok(listing);
        }
        self.change_payout_hold(
            ctx,
            realm_id,
            listing_id,
            hold_until,
            EventSource::RiskEngine,
        )
    }

    fn change_payout_hold(
        &mut self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        listing_id: ListingId,
        hold_until: DateTime<Utc>,
        source: EventSource,
    ) -> Result<AuctionListing> {
        let now = self.engine.clock.now();
        let mut listing = self.engine.realm_listing(realm_id, listing_id)?;
        listing.ensure_payout_holdable("set_payout_hold")?;
        listing.payout_hold_until = Some(hold_until);
        listing.version += 1;
        self.engine.auctions.insert(listing_id, listing.clone());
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
            source,
            EventType::AuctionPayoutHeld,
            Some(ctx.reason.clone()),
            None,
            Some(json!({ "listing_id": listing_id, "payout_hold_until": hold_until })),
            vec![EntityRef::new(EntityType::Listing, listing_id.to_string())],
            now,
        );
        Ok(listing)
    }
}

/// Everything known about a rollback before any mutation.
struct RollbackAssessment {
    /// Items to give back, with the external account of their previous owner.
    returns: Vec<(RollbackItemReturn, AccountId)>,
    /// Minted or crafted items to destroy.
    removals: Vec<InstanceId>,
    /// Craft inputs to give back, with the external account of their owner.
    restores: Vec<(CraftConsumedItem, AccountId, CraftInputRestore)>,
    /// Items that cannot be given back and are marked for review by `Compensating` mode.
    taints: Vec<InstanceId>,
    /// Held payouts that the reversal empties.
    held_listings: Vec<ListingId>,
    /// Provider grants reversed by this rollback.
    provider_grants: Vec<(RealmId, ProviderTxId)>,
    /// First provider grant that a chargeback already took back.
    already_clawed_back: Option<ProviderTxId>,
    legs: Vec<RollbackLeg>,
    /// What the legs took instead of money that may still come back.
    replaced: Vec<(String, String)>,
    warnings: Vec<String>,
    balances: RollbackBalanceCheck,
    items: Vec<RollbackItemAssessment>,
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
            blocking_reasons: self.hard.iter().chain(&self.soft).cloned().collect(),
            warnings: self.warnings,
            hard_blocking_reasons: self.hard,
            removed_items: Vec::new(),
            restored_items: Vec::new(),
        }
    }
}

impl MemoryEngine {
    fn realm_listing(&self, realm_id: &RealmId, listing_id: ListingId) -> Result<AuctionListing> {
        self.auctions
            .get(&listing_id)
            .filter(|l| &l.realm_id == realm_id)
            .cloned()
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "listing".to_string(),
                entity_id: listing_id.to_string(),
            })
    }

    fn external_account(&self, subject: SubjectId) -> Option<AccountId> {
        self.subject_identities
            .get(&subject)
            .and_then(|identity| identity.external_account_id.clone())
    }

    fn live_item(
        &self,
        realm_id: &RealmId,
        instance_id: InstanceId,
    ) -> (Option<&ItemInstance>, Option<SubjectId>) {
        let live = self
            .items
            .get(&instance_id)
            .filter(|i| &i.realm_id == realm_id);
        let owner = live.and_then(|i| {
            self.subjects
                .get(&(realm_id.clone(), i.account_id.clone()))
                .copied()
        });
        (live, owner)
    }

    /// Creates the bucket `key` of a wallet as a copy of its bucket `renewed` with another expiry.
    fn ensure_renewed_bucket(&mut self, renewed: &str, key: &str) {
        if renewed == key {
            return;
        }
        self.remember_origins(vec![(key.to_string(), renewed.to_string())]);
        if let Some(bucket) = self.currency_accounts.get(&renewed.to_string()).cloned() {
            self.ensure_currency_account(
                key.to_string(),
                &bucket.realm_id,
                &bucket.account_id,
                bucket.character_id,
                &bucket.currency_id,
                bucket.bucket,
                account_key_expiry(key),
                false,
            );
        }
    }

    fn payout_state(&self, sale: &RollbackSale) -> SalePayoutState {
        let status = self
            .auctions
            .get(&sale.listing_id)
            .map_or(PayoutStatus::Settled, |l| l.payout_status);
        let listing_ref = EntityRef::new(EntityType::Listing, sale.listing_id.to_string());
        let released = self
            .events
            .iter()
            .rev()
            .find(|e| {
                e.event_type == EventType::AuctionPayoutSettled
                    && e.entity_refs.contains(&listing_ref)
            })
            .and_then(|e| e.state_after.as_ref());
        SalePayoutState::resolve(status, released)
    }

    fn item_fates(
        &self,
        realm_id: &RealmId,
        target_tx_id: TxId,
        plan: &RollbackPlan,
    ) -> BTreeMap<InstanceId, ItemFate> {
        let refs: BTreeMap<EntityRef, InstanceId> = (plan.item_ids().into_iter())
            .map(|id| (EntityRef::new(EntityType::Item, id.to_string()), id))
            .collect();
        let target = self.events.iter().rposition(|e| e.tx_id == target_tx_id);
        let others = self.events.iter().enumerate().filter(|(_, e)| {
            &e.realm_id == realm_id && e.tx_id != target_tx_id && e.event_type.is_item_history()
        });
        let history: Vec<_> = others
            .flat_map(|(at, e)| {
                let touched = e.entity_refs.iter().filter_map(|r| refs.get(r));
                touched.map(move |id| ItemHistoryEvent {
                    instance_id: *id,
                    tx_id: e.tx_id,
                    event: e.into(),
                    recorded_later: Some(at) > target,
                })
            })
            .collect();
        plan.item_fates(&history)
    }

    fn assess_rollback(
        &self,
        realm_id: &RealmId,
        target_tx_id: TxId,
        now: DateTime<Utc>,
    ) -> Result<RollbackAssessment> {
        let events: Vec<_> = self
            .events
            .iter()
            .filter(|e| &e.realm_id == realm_id && e.tx_id == target_tx_id)
            .collect();
        if events.is_empty() {
            return Err(EconomyError::NotFound {
                entity_type: "tx".to_string(),
                entity_id: target_tx_id.to_string(),
            });
        }
        let plan = RollbackPlan::build(events.into_iter().map(Into::into), &[]);
        let fates = self.item_fates(realm_id, target_tx_id, &plan);
        let fate = |id: &InstanceId| fates.get(id).copied().unwrap_or_default();
        let mut out = RollbackAssessment {
            returns: Vec::new(),
            removals: Vec::new(),
            restores: Vec::new(),
            taints: Vec::new(),
            held_listings: Vec::new(),
            provider_grants: Vec::new(),
            already_clawed_back: None,
            legs: Vec::new(),
            replaced: Vec::new(),
            warnings: Vec::new(),
            balances: RollbackBalanceCheck::default(),
            items: Vec::new(),
            soft: Vec::new(),
            hard: plan.unsupported.clone(),
        };
        if self
            .rolled_back
            .contains_key(&(realm_id.clone(), target_tx_id))
        {
            out.hard
                .push("transaction was already rolled back".to_string());
        }
        for (key, grant) in self
            .iap_grants
            .iter()
            .filter(|(_, g)| &g.realm_id == realm_id && g.tx_id == target_tx_id)
        {
            if grant.clawed_back_at.is_some() {
                out.hard.push(format!(
                    "provider transaction `{}` was already clawed back",
                    grant.provider_tx_id
                ));
                out.already_clawed_back = Some(grant.provider_tx_id.clone());
            }
            out.provider_grants.push(key.clone());
        }

        for moved in &plan.returns {
            let (live, owner) = self.live_item(realm_id, moved.instance_id);
            let mut status =
                assess_returned_item(moved, live, owner, fate(&moved.instance_id), now);
            if status == RollbackItemStatus::CleanReturnable {
                match self.external_account(moved.previous_owner) {
                    Some(account) => out.returns.push((moved.clone(), account)),
                    None => {
                        out.soft.push(format!(
                            "original owner for item {} was anonymized or missing",
                            moved.instance_id
                        ));
                        status = RollbackItemStatus::MovedDownstream;
                        out.taints.push(moved.instance_id);
                    }
                }
            } else {
                out.soft
                    .push(describe_rollback_obstacle(moved.instance_id, status));
                if live.is_some() {
                    out.taints.push(moved.instance_id);
                }
            }
            out.items.push(RollbackItemAssessment {
                instance_id: moved.instance_id,
                original_owner_subject: Some(moved.previous_owner),
                current_owner_subject: owner,
                status,
            });
        }

        let minted = plan.minted.iter().map(|item| (item, false));
        let crafted = plan.crafted.iter().map(|item| (item, true));
        for (created, is_craft) in minted.chain(crafted) {
            let id = created.instance_id;
            let (live, owner) = self.live_item(realm_id, id);
            let status = assess_created_item(created, live, owner, fate(&id), now);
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
            let (live, owner) = self.live_item(realm_id, id);
            let restore = assess_consumed_item(consumed, live, owner, fate(&id), now);
            match (
                restore,
                self.external_account(consumed.item.owner_subject_id),
            ) {
                (Ok(restore), Some(account)) => {
                    out.restores.push((consumed.clone(), account, restore));
                }
                (Ok(_), None) => out
                    .hard
                    .push(format!("owner of craft input {id} was anonymized")),
                (Err(reason), _) => out.hard.push(reason),
            }
        }

        match plan.currency_legs(now, |sale| self.payout_state(sale)) {
            Ok(legs) => {
                let mut buckets =
                    self.promo_buckets(legs.iter().map(|l| l.posting.account_key.as_str()));
                let legs = redirect_promo_legs(legs, &mut buckets, now);
                out.replaced = buckets.take_replaced();
                out.warnings = expired_credit_warnings(&legs, now);
                out.legs = legs;
            }
            Err(reason) => out.hard.push(reason),
        }
        out.held_listings = plan
            .sales
            .iter()
            .filter(|sale| self.payout_state(sale) == SalePayoutState::Held)
            .map(|sale| sale.listing_id)
            .collect();
        out.balances = check_rollback_balances(&out.legs, |key| {
            self.currency_accounts.get(&key.to_string())
        });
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
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_rollback(
        &mut self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        target_tx_id: TxId,
        mode: RollbackMode,
        idempotency_key: &IdempotencyKey,
        plan: RollbackAssessment,
        corr: CorrelationId,
        now: DateTime<Utc>,
    ) -> Result<RollbackReport> {
        if let Some(provider_tx_id) = &plan.already_clawed_back {
            return Err(EconomyError::AlreadyClawedBack {
                provider_tx_id: provider_tx_id.to_string(),
            });
        }
        let blocking: Vec<&str> = match mode {
            RollbackMode::Compensating => plan.hard.iter().map(String::as_str).collect(),
            _ => plan
                .hard
                .iter()
                .chain(&plan.soft)
                .map(String::as_str)
                .collect(),
        };
        if !blocking.is_empty() {
            return Err(EconomyError::RollbackBlocked {
                tx_id: target_tx_id,
                reason: blocking.join("; "),
            });
        }

        let rollback_tx_id = self.new_tx_id(now);
        self.rolled_back
            .insert((realm_id.clone(), target_tx_id), rollback_tx_id);
        for key in plan.balances.negative_accounts.keys() {
            if let Some(account) = self.currency_accounts.get_mut(key) {
                account.allow_negative = true;
            }
        }
        self.remember_origins(plan.replaced);
        let mut postings: BTreeMap<CurrencyId, Vec<CurrencyPosting>> = BTreeMap::new();
        for leg in plan.legs {
            if let Some(renewed) = &leg.renews {
                self.ensure_renewed_bucket(renewed, &leg.posting.account_key);
            }
            postings
                .entry(leg.currency_id)
                .or_default()
                .push(leg.posting);
        }
        for (currency, postings) in &postings {
            self.apply_postings(realm_id, currency, postings)?;
        }
        for listing_id in plan.held_listings {
            if let Some(listing) = self.auctions.get_mut(&listing_id) {
                listing.payout_status = PayoutStatus::None;
                listing.payout_hold_until = None;
                listing.payout_amount = 0;
                listing.payout_escrow_legs.clear();
                listing.version += 1;
            }
        }
        for key in &plan.provider_grants {
            if let Some(grant) = self.iap_grants.get_mut(key) {
                grant.clawed_back_at = Some(now);
            }
        }

        let mut touched = BTreeSet::new();
        for (moved, account) in plan.returns {
            if let Some(item) = self.items.get_mut(&moved.instance_id) {
                item.account_id = account;
                item.character_id = moved.previous_character;
                item.container_id = moved.previous_container;
                item.binding_policy = moved.previous_binding.unwrap_or(item.binding_policy);
                item.version += 1;
                touched.insert(moved.instance_id);
            }
        }
        for id in &plan.removals {
            self.items.remove(id);
            touched.insert(*id);
        }
        let mut restored_items = Vec::with_capacity(plan.restores.len());
        for (consumed, account, restore) in plan.restores {
            let before = consumed.item;
            let id = before.instance_id;
            match restore {
                CraftInputRestore::Recreate => {
                    self.items.insert(
                        id,
                        ItemInstance {
                            instance_id: id,
                            realm_id: before.realm_id,
                            template_id: before.template_id,
                            account_id: account,
                            character_id: before.character_id,
                            container_id: before.container_id,
                            quantity: before.quantity,
                            binding_policy: before.binding_policy,
                            lock: None,
                            version: before.version.saturating_add(1),
                            metadata: before.metadata,
                        },
                    );
                }
                CraftInputRestore::AddUnits => {
                    if let Some(item) = self.items.get_mut(&id) {
                        item.quantity = checked_add_i64(
                            item.quantity,
                            consumed.consumed_quantity,
                            "rollback_restore_input",
                        )?;
                        item.version += 1;
                    }
                }
            }
            touched.insert(id);
            restored_items.push(id);
        }
        // Reached in Compensating mode only: in Strict mode every taint is a blocking reason.
        for id in &plan.taints {
            if let Some(item) = self.items.get_mut(id) {
                item.metadata = apply_merge_patch(
                    &item.metadata,
                    &json!({ "tainted": true, "tainted_by_tx": target_tx_id }),
                );
                item.version += 1;
                touched.insert(*id);
            }
        }

        let mut entity_refs = vec![EntityRef::new(
            EntityType::Account,
            ctx.operator_id.to_string(),
        )];
        entity_refs.extend(
            touched
                .iter()
                .map(|id| EntityRef::new(EntityType::Item, id.to_string())),
        );
        self.record_event(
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
                "tainted_items": &plan.taints,
                "removed_items": &plan.removals,
                "restored_items": &restored_items,
                "currency_reversals": &plan.balances.deltas,
            })),
            entity_refs,
            now,
        );
        Ok(RollbackReport {
            target_tx_id,
            rollback_tx_id: Some(rollback_tx_id),
            mode,
            executed: true,
            items: plan.items,
            currency_reversals: plan.balances.deltas,
            tainted_items: plan.taints,
            blocking_reasons: plan.soft,
            warnings: plan.warnings,
            hard_blocking_reasons: Vec::new(),
            removed_items: plan.removals,
            restored_items,
        })
    }
}

impl MemorySweeperOps<'_> {
    /// Settles up to `batch_size` expired active auctions: sells to highest bidder if present
    /// (honoring any payout hold), or unlocks item & forfeits deposit if no bids. Realms with
    /// paused auctions are skipped, so a pause never burns a deposit.
    pub fn sweep_expired_auctions(&mut self, batch_size: usize) -> Result<usize> {
        let now = self.engine.clock.now();
        let due = |l: &AuctionListing| l.status == AuctionStatus::Active && l.expires_at <= now;
        Ok(self.sweep_listings(
            batch_size,
            "sweep_expired_auctions",
            due,
            Self::settle_expired,
        ))
    }

    /// Applies `settle` atomically to each due listing of an unpaused realm until `batch_size`
    /// succeeded. A failing listing is left untouched, recorded, and skipped.
    fn sweep_listings(
        &mut self,
        batch_size: usize,
        action: &str,
        due: impl Fn(&AuctionListing) -> bool,
        settle: impl Fn(&mut Self, AuctionListing, CorrelationId, DateTime<Utc>) -> Result<()>,
    ) -> usize {
        let now = self.engine.clock.now();
        let rows: Vec<AuctionListing> = self
            .engine
            .auctions
            .values()
            .filter(|l| due(l) && !self.engine.auctions_paused(&l.realm_id))
            .cloned()
            .collect();
        let mut count = 0;
        for listing in rows {
            if count == batch_size {
                break;
            }
            let (realm_id, listing_id) = (listing.realm_id.clone(), listing.listing_id);
            let corr = self.engine.new_correlation_id(now);
            let sp = self.engine.begin();
            let res = settle(self, listing, corr, now);
            match self.engine.end(sp, res) {
                Ok(()) => count += 1,
                Err(err) => self.engine.record_rejection(
                    &realm_id,
                    corr,
                    None,
                    None,
                    Some(EntityType::Listing),
                    Some(listing_id.to_string()),
                    action,
                    &err,
                    now,
                ),
            }
        }
        count
    }

    fn settle_expired(
        &mut self,
        mut listing: AuctionListing,
        corr: CorrelationId,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let tx_id = self.engine.new_tx_id(now);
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
                self.engine
                    .apply_postings(&listing.realm_id, &listing.currency_id, &postings)?;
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
        Ok(())
    }

    /// Releases up to `batch_size` delayed auction payouts whose `payout_hold_until <= now`,
    /// skipping realms with paused auctions.
    pub fn sweep_due_auction_payouts(&mut self, batch_size: usize) -> Result<usize> {
        let now = self.engine.clock.now();
        let due = |l: &AuctionListing| {
            l.status == AuctionStatus::Sold
                && l.payout_status == PayoutStatus::Held
                && l.payout_hold_until.is_some_and(|t| t <= now)
        };
        Ok(self.sweep_listings(
            batch_size,
            "sweep_due_auction_payouts",
            due,
            Self::release_payout,
        ))
    }

    fn release_payout(
        &mut self,
        mut listing: AuctionListing,
        corr: CorrelationId,
        now: DateTime<Utc>,
    ) -> Result<()> {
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
        let credits = self.engine.seller_credits(
            &listing,
            &seller_owner_id,
            &listing.payout_escrow_legs,
            now,
        );
        postings.extend(credits.iter().map(|leg| CurrencyPosting {
            account_key: leg.account_key.clone(),
            delta: leg.amount,
        }));
        self.engine
            .apply_postings(&listing.realm_id, &listing.currency_id, &postings)?;

        listing.payout_status = PayoutStatus::Settled;
        listing.payout_escrow_legs.clear();
        listing.version += 1;
        self.engine
            .auctions
            .insert(listing.listing_id, listing.clone());

        let tx_id = self.engine.new_tx_id(now);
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
                "seller_payout_legs": credits,
            })),
            vec![
                EntityRef::new(EntityType::Listing, listing.listing_id.to_string()),
                EntityRef::new(EntityType::Account, seller_owner_str),
            ],
            now,
        );
        Ok(())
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
