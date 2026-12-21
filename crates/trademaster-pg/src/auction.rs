//! PostgreSQL escrow-backed Auction House (`create_auction`, `place_bid`, `buyout_auction`,
//! `cancel_auction`, CQRS `search_auctions`, `sweep_expired_auctions`, `sweep_due_auction_payouts`).
//!
//! Strictly enforces the global acyclic lock hierarchy:
//! `idempotency_keys` -> `auction_listings (listing_id ASC)` -> `item_instances (ASC)`
//! -> `currency_accounts (account_key ASC, single pass)`.

use crate::PgEconomy;
use crate::admin::AdminOps;
use crate::error::map_sqlx_error;
use crate::internal::{TxFailure, TxResult, decode_currency_row};
use crate::migrate::advisory_lock_key;
use crate::player::PlayerOps;
use crate::sweeper::SweeperOps;
use chrono::{DateTime, Utc};
use rand::Rng;
use serde_json::{Value, json};
use sqlx::{Postgres, Row, Transaction};
use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;
use trademaster_domain::{
    AccountId, AdminContext, AuctionBidResult, AuctionListing, AuctionSearchFilter,
    AuctionSearchRow, AuctionSettlementResult, AuctionStatus, CharacterId, ContainerId,
    CorrelationId, CurrencyAccount, CurrencyBucket, CurrencyId, CurrencyPosting, EconomyError,
    EntityRef, EntityType, EscrowCurrencyLeg, EventId, EventSource, EventType, IdempotencyKey,
    InstanceId, ListingId, LockKind, PayoutStatus, PostAuctionRequest, PreparedAuctionBuyoutToken,
    PreparedTokenId, RealmId, Result, SpendPriority, TemplateId, TxId, auction_event_snapshot,
    escrow_auction_bid_account_key, escrow_auction_deposit_account_key,
    escrow_auction_payout_account_key, item_event_snapshot, plan_spend_split,
    player_currency_account_key, system_sink_stripe, validate_transfer_binding,
};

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

impl PgEconomy {
    pub(crate) async fn lock_auction_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        listing_id: ListingId,
    ) -> TxResult<AuctionListing> {
        let sql = self.sql(
            "SELECT listing_id, realm_id, seller_account_id, seller_character_id, instance_id, \
                    template_id, valuation_bucket, quantity, metadata, currency_id, \
                    starting_bid, min_increment, buyout_price, listing_deposit, tax_bps, \
                    extend_on_late_bid_secs, highest_bidder_account_id, highest_bidder_character_id, \
                    highest_bidder_receive_container, highest_bid, status, payout_status, \
                    payout_hold_until, payout_amount, version, created_at, expires_at, closed_at \
             FROM {{S}}.auction_listings \
             WHERE realm_id = $1 AND listing_id = $2 \
             FOR UPDATE",
        );
        let row = sqlx::query(&sql)
            .bind(realm_id.as_str())
            .bind(listing_id.as_uuid())
            .fetch_optional(&mut **tx)
            .await?
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "listing".to_string(),
                entity_id: listing_id.to_string(),
            })?;
        self.hydrate_auction_in_tx(tx, &row).await
    }

    pub(crate) async fn hydrate_auction_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        row: &sqlx::postgres::PgRow,
    ) -> TxResult<AuctionListing> {
        let listing_id = ListingId::from_uuid(row.try_get("listing_id")?);
        let realm_id = RealmId::new(row.try_get::<String, _>("realm_id")?)?;
        let seller_char: Option<String> = row.try_get("seller_character_id")?;
        let bidder_acc: Option<String> = row.try_get("highest_bidder_account_id")?;
        let bidder_char: Option<String> = row.try_get("highest_bidder_character_id")?;
        let bidder_recv: Option<String> = row.try_get("highest_bidder_receive_container")?;

        let legs_sql = self.sql(
            "SELECT escrow_kind, source_account_key, bucket, expires_at, amount \
             FROM {{S}}.auction_escrow_legs \
             WHERE listing_id = $1 \
             ORDER BY escrow_kind ASC, source_account_key ASC",
        );
        let mut bid_legs = Vec::new();
        let mut deposit_legs = Vec::new();
        let mut payout_legs = Vec::new();
        for r in sqlx::query(&legs_sql)
            .bind(listing_id.as_uuid())
            .fetch_all(&mut **tx)
            .await?
        {
            let kind: String = r.try_get("escrow_kind")?;
            let leg = EscrowCurrencyLeg {
                source_account_key: r.try_get("source_account_key")?,
                bucket: CurrencyBucket::from_str(&r.try_get::<String, _>("bucket")?)?,
                expires_at: r.try_get("expires_at")?,
                amount: r.try_get("amount")?,
            };
            match kind.as_str() {
                "bid" => bid_legs.push(leg),
                "deposit" => deposit_legs.push(leg),
                "payout" => payout_legs.push(leg),
                _ => {}
            }
        }

        Ok(AuctionListing {
            listing_id,
            realm_id,
            seller_account_id: AccountId::new(row.try_get::<String, _>("seller_account_id")?)?,
            seller_character_id: seller_char.map(CharacterId::new).transpose()?,
            instance_id: InstanceId::from_uuid(row.try_get("instance_id")?),
            template_id: TemplateId::new(row.try_get::<String, _>("template_id")?)?,
            valuation_bucket: row.try_get("valuation_bucket")?,
            quantity: row.try_get("quantity")?,
            metadata: row.try_get("metadata")?,
            currency_id: CurrencyId::new(row.try_get::<String, _>("currency_id")?)?,
            starting_bid: row.try_get("starting_bid")?,
            min_increment: row.try_get("min_increment")?,
            buyout_price: row.try_get("buyout_price")?,
            listing_deposit: row.try_get("listing_deposit")?,
            deposit_escrow_legs: deposit_legs,
            tax_bps: row.try_get("tax_bps")?,
            extend_on_late_bid_secs: row.try_get("extend_on_late_bid_secs")?,
            highest_bidder_account_id: bidder_acc.map(AccountId::new).transpose()?,
            highest_bidder_character_id: bidder_char.map(CharacterId::new).transpose()?,
            highest_bidder_receive_container: bidder_recv.map(ContainerId::new).transpose()?,
            highest_bid: row.try_get("highest_bid")?,
            bid_escrow_legs: bid_legs,
            status: AuctionStatus::from_str(&row.try_get::<String, _>("status")?)?,
            payout_status: PayoutStatus::from_str(&row.try_get::<String, _>("payout_status")?)?,
            payout_hold_until: row.try_get("payout_hold_until")?,
            payout_amount: row.try_get("payout_amount")?,
            payout_escrow_legs: payout_legs,
            version: row.try_get("version")?,
            created_at: row.try_get("created_at")?,
            expires_at: row.try_get("expires_at")?,
            closed_at: row.try_get("closed_at")?,
        })
    }

    async fn replace_auction_escrow_legs_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        listing_id: ListingId,
        escrow_kind: &str,
        legs: &[EscrowCurrencyLeg],
    ) -> TxResult<()> {
        let del = self.sql(
            "DELETE FROM {{S}}.auction_escrow_legs WHERE listing_id = $1 AND escrow_kind = $2",
        );
        sqlx::query(&del)
            .bind(listing_id.as_uuid())
            .bind(escrow_kind)
            .execute(&mut **tx)
            .await?;

        let ins = self.sql(
            "INSERT INTO {{S}}.auction_escrow_legs \
             (listing_id, escrow_kind, source_account_key, bucket, expires_at, amount) \
             VALUES ($1, $2, $3, $4, $5, $6)",
        );
        for leg in legs {
            if leg.amount <= 0 {
                continue;
            }
            sqlx::query(&ins)
                .bind(listing_id.as_uuid())
                .bind(escrow_kind)
                .bind(&leg.source_account_key)
                .bind(leg.bucket.as_str())
                .bind(leg.expires_at)
                .bind(leg.amount)
                .execute(&mut **tx)
                .await?;
        }
        Ok(())
    }

    async fn upsert_auction_projection_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        listing: &AuctionListing,
    ) -> TxResult<()> {
        let sql = self.sql(
            "INSERT INTO {{S}}.auction_search_projection \
             (listing_id, realm_id, template_id, valuation_bucket, quantity, currency_id, \
              current_price, buyout_price, expires_at, metadata) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
             ON CONFLICT (listing_id) DO UPDATE \
             SET current_price = EXCLUDED.current_price, \
                 expires_at = EXCLUDED.expires_at, \
                 metadata = EXCLUDED.metadata",
        );
        sqlx::query(&sql)
            .bind(listing.listing_id.as_uuid())
            .bind(listing.realm_id.as_str())
            .bind(listing.template_id.as_str())
            .bind(&listing.valuation_bucket)
            .bind(listing.quantity)
            .bind(listing.currency_id.as_str())
            .bind(listing.highest_bid.unwrap_or(listing.starting_bid))
            .bind(listing.buyout_price)
            .bind(listing.expires_at)
            .bind(&listing.metadata)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    async fn delete_auction_projection_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        listing_id: ListingId,
    ) -> TxResult<()> {
        let sql = self.sql("DELETE FROM {{S}}.auction_search_projection WHERE listing_id = $1");
        sqlx::query(&sql)
            .bind(listing_id.as_uuid())
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    /// Captures active order-book snapshot from `auction_search_projection` (min price & count of
    /// cheaper active listings) for `AH_ORDERBOOK_SKIP` anti-RMT detection, then inserts a GDPR-safe
    /// row into `auction_sales_history`.
    #[allow(clippy::too_many_arguments)]
    async fn record_auction_sale_history_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        listing: &AuctionListing,
        seller_subj: trademaster_domain::SubjectId,
        buyer_subj: trademaster_domain::SubjectId,
        sale_price: i64,
        now: DateTime<Utc>,
    ) -> TxResult<(Option<i64>, i32)> {
        let unit_price = (sale_price / listing.quantity.max(1)).max(1);
        let ob_sql = self.sql(
            "SELECT MIN(COALESCE(buyout_price, current_price) / GREATEST(quantity, 1))::BIGINT AS min_unit, \
                    COUNT(*) FILTER (WHERE (COALESCE(buyout_price, current_price) / GREATEST(quantity, 1)) < $5)::INT AS cheaper_cnt \
             FROM {{S}}.auction_search_projection \
             WHERE realm_id = $1 AND template_id = $2 AND valuation_bucket = $3 \
               AND currency_id = $4 AND expires_at > $6 AND listing_id <> $7",
        );
        let ob_row = sqlx::query(&ob_sql)
            .bind(listing.realm_id.as_str())
            .bind(listing.template_id.as_str())
            .bind(&listing.valuation_bucket)
            .bind(listing.currency_id.as_str())
            .bind(unit_price)
            .bind(now)
            .bind(listing.listing_id.as_uuid())
            .fetch_one(&mut **tx)
            .await?;
        let min_active_price: Option<i64> = ob_row.try_get("min_unit")?;
        let cheaper_count: i32 = ob_row.try_get("cheaper_cnt")?;

        let sale_id = EventId::new_v7(now);
        let ins_sql = self.sql(
            "INSERT INTO {{S}}.auction_sales_history \
             (sale_id, listing_id, realm_id, seller_subject_id, buyer_subject_id, template_id, \
              valuation_bucket, currency_id, quantity, total_price, unit_price, listing_created_at, \
              sold_at, min_active_market_price, cheaper_active_count) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)",
        );
        sqlx::query(&ins_sql)
            .bind(sale_id.as_uuid())
            .bind(listing.listing_id.as_uuid())
            .bind(listing.realm_id.as_str())
            .bind(seller_subj.as_uuid())
            .bind(buyer_subj.as_uuid())
            .bind(listing.template_id.as_str())
            .bind(&listing.valuation_bucket)
            .bind(listing.currency_id.as_str())
            .bind(listing.quantity)
            .bind(sale_price)
            .bind(unit_price)
            .bind(listing.created_at)
            .bind(now)
            .bind(min_active_price)
            .bind(cheaper_count)
            .execute(&mut **tx)
            .await?;

        Ok((min_active_price, cheaper_count))
    }

    /// Settles an already-locked `Active` auction listing as `Sold` (used by both buyout & expiry sweeper).
    /// Lock order inside: `item_instances (ASC)` -> `currency_accounts (ASC, ONE single pass)`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn settle_auction_sold_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        mut listing: AuctionListing,
        buyer_account: &AccountId,
        buyer_character: Option<CharacterId>,
        buyer_receive_container: ContainerId,
        sale_price: i64,
        direct_buyer_priority: Option<SpendPriority>,
        event_type: EventType,
        source: EventSource,
        idempotency_key: Option<&IdempotencyKey>,
        tx_id: TxId,
        corr: CorrelationId,
        now: DateTime<Utc>,
    ) -> TxResult<AuctionSettlementResult> {
        // 1. Lock the escrowed item instance FIRST (strict lock order: listing -> item -> currency).
        let mut items = self
            .lock_items_ordered_in_tx(tx, &listing.realm_id, &[listing.instance_id])
            .await?;
        let item = items
            .remove(&listing.instance_id)
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "item".to_string(),
                entity_id: listing.instance_id.to_string(),
            })?;

        let seller_subj = self
            .ensure_subject_in_tx(tx, &listing.realm_id, &listing.seller_account_id, now)
            .await?;
        let buyer_subj = self
            .ensure_subject_in_tx(tx, &listing.realm_id, buyer_account, now)
            .await?;
        let seller_owner_str = seller_subj.to_string();
        let buyer_owner_str = buyer_subj.to_string();

        let (seller_net, tax_burned) = listing.compute_sale_split(sale_price)?;
        let payout_held = listing.payout_hold_until.is_some_and(|h| h > now) && seller_net > 0;

        // Pre-create all needed currency accounts (tax sink, payout escrow, seller recipient buckets)
        // BEFORE acquiring the single ascending `FOR UPDATE` pass on `currency_accounts`!
        let mut keys_to_lock: BTreeSet<String> = BTreeSet::new();

        let tax_key = if tax_burned > 0 {
            let k = system_sink_stripe(
                &listing.realm_id,
                "marketplace_tax",
                &listing.currency_id,
                rand::rng().random(),
            );
            self.ensure_currency_account_in_tx(
                tx,
                &k,
                &listing.realm_id,
                "system",
                None,
                &listing.currency_id,
                CurrencyBucket::Free,
                None,
                true,
            )
            .await?;
            keys_to_lock.insert(k.clone());
            Some(k)
        } else {
            None
        };

        let payout_key = if payout_held {
            let k = escrow_auction_payout_account_key(
                &listing.realm_id,
                listing.listing_id,
                &listing.currency_id,
            );
            self.ensure_currency_account_in_tx(
                tx,
                &k,
                &listing.realm_id,
                "escrow",
                None,
                &listing.currency_id,
                CurrencyBucket::Free,
                None,
                false,
            )
            .await?;
            keys_to_lock.insert(k.clone());
            Some(k)
        } else {
            None
        };

        // Include deposit escrow & its source refund legs if deposit > 0.
        let dep_key = if listing.listing_deposit > 0 {
            let k = escrow_auction_deposit_account_key(
                &listing.realm_id,
                listing.listing_id,
                &listing.currency_id,
            );
            keys_to_lock.insert(k.clone());
            for leg in &listing.deposit_escrow_legs {
                keys_to_lock.insert(leg.source_account_key.clone());
            }
            Some(k)
        } else {
            None
        };

        // Include existing bid escrow & legs (either used to pay on winning expiry, or refunded on buyout).
        let prev_bid_amt = listing.highest_bid.unwrap_or(0);
        let bid_key = escrow_auction_bid_account_key(
            &listing.realm_id,
            listing.listing_id,
            &listing.currency_id,
        );
        if prev_bid_amt > 0 {
            keys_to_lock.insert(bid_key.clone());
            for leg in &listing.bid_escrow_legs {
                keys_to_lock.insert(leg.source_account_key.clone());
            }
        }

        // If buyout (direct buyer payment), discover buyer accounts & ensure matching seller buckets exist.
        let mut expected_buyer_buckets: Vec<(CurrencyBucket, Option<DateTime<Utc>>)> = Vec::new();
        if direct_buyer_priority.is_some() {
            let find_buyer = self.sql(
                "SELECT account_key, bucket, expires_at FROM {{S}}.currency_accounts \
                 WHERE realm_id = $1 AND account_id = $2 \
                   AND character_id IS NOT DISTINCT FROM $3 AND currency_id = $4",
            );
            for r in sqlx::query(&find_buyer)
                .bind(listing.realm_id.as_str())
                .bind(&buyer_owner_str)
                .bind(buyer_character.as_ref().map(CharacterId::as_str))
                .bind(listing.currency_id.as_str())
                .fetch_all(&mut **tx)
                .await?
            {
                let k: String = r.try_get("account_key")?;
                let b = CurrencyBucket::from_str(&r.try_get::<String, _>("bucket")?)?;
                let e: Option<DateTime<Utc>> = r.try_get("expires_at")?;
                keys_to_lock.insert(k);
                expected_buyer_buckets.push((b, e));
            }
            // If buyer was also the previous highest bidder, their refunded legs may add buckets!
            for leg in &listing.bid_escrow_legs {
                expected_buyer_buckets.push((leg.bucket, leg.expires_at));
            }
        } else {
            for leg in &listing.bid_escrow_legs {
                expected_buyer_buckets.push((leg.bucket, leg.expires_at));
            }
        }

        if !payout_held && seller_net > 0 {
            for (b, e) in &expected_buyer_buckets {
                let sk = player_currency_account_key(
                    &listing.realm_id,
                    &seller_owner_str,
                    listing.seller_character_id.as_ref(),
                    &listing.currency_id,
                    *b,
                    *e,
                );
                self.ensure_currency_account_in_tx(
                    tx,
                    &sk,
                    &listing.realm_id,
                    &seller_owner_str,
                    listing.seller_character_id.as_ref(),
                    &listing.currency_id,
                    *b,
                    *e,
                    false,
                )
                .await?;
                keys_to_lock.insert(sk);
            }
        }

        // 2. Single-pass canonical lock over ALL involved currency accounts (`ORDER BY account_key ASC FOR UPDATE`).
        let sorted_keys: Vec<String> = keys_to_lock.into_iter().collect();
        let lock_sql = self.sql(
            "SELECT account_key, realm_id, account_id, character_id, currency_id, bucket, \
                    expires_at, balance, allow_negative, version \
             FROM {{S}}.currency_accounts \
             WHERE account_key = ANY($1) \
             ORDER BY account_key ASC \
             FOR UPDATE",
        );
        let mut locked_accts: BTreeMap<String, CurrencyAccount> = BTreeMap::new();
        for row in sqlx::query(&lock_sql)
            .bind(&sorted_keys)
            .fetch_all(&mut **tx)
            .await?
        {
            let acc = decode_currency_row(&row)?;
            locked_accts.insert(acc.account_key.clone(), acc);
        }

        let mut postings: Vec<CurrencyPosting> = Vec::new();
        let mut outbid_refunded_subj: Option<(trademaster_domain::SubjectId, i64)> = None;

        // Determine payment legs & debit side.
        let payment_legs: Vec<EscrowCurrencyLeg> = if let Some(priority) = direct_buyer_priority {
            // Buyout: first refund any existing highest bidder from `bid_key`.
            let mut refund_credits: BTreeMap<String, i64> = BTreeMap::new();
            if prev_bid_amt > 0 {
                postings.push(CurrencyPosting {
                    account_key: bid_key.clone(),
                    delta: -prev_bid_amt,
                });
                for leg in &listing.bid_escrow_legs {
                    postings.push(CurrencyPosting {
                        account_key: leg.source_account_key.clone(),
                        delta: leg.amount,
                    });
                    *refund_credits
                        .entry(leg.source_account_key.clone())
                        .or_insert(0) += leg.amount;
                }
                if let Some(prev_acc) = &listing.highest_bidder_account_id {
                    let ps = self
                        .ensure_subject_in_tx(tx, &listing.realm_id, prev_acc, now)
                        .await?;
                    outbid_refunded_subj = Some((ps, prev_bid_amt));
                }
            }

            let buyer_accts: Vec<CurrencyAccount> = locked_accts
                .values()
                .filter(|a| {
                    a.account_id.as_str() == buyer_owner_str
                        && a.character_id == buyer_character
                        && a.currency_id == listing.currency_id
                })
                .map(|a| {
                    let mut c = a.clone();
                    if let Some(&cr) = refund_credits.get(&c.account_key) {
                        c.balance = c.balance.saturating_add(cr);
                    }
                    c
                })
                .collect();
            let planned = plan_spend_split(
                &buyer_accts,
                buyer_account,
                &listing.currency_id,
                sale_price,
                priority,
                now,
            )?;
            let mut legs = Vec::with_capacity(planned.len());
            for leg in planned {
                postings.push(CurrencyPosting {
                    account_key: leg.source_account_key.clone(),
                    delta: -leg.amount,
                });
                legs.push(EscrowCurrencyLeg {
                    source_account_key: leg.source_account_key,
                    bucket: leg.bucket,
                    expires_at: leg.expires_at,
                    amount: leg.amount,
                });
            }
            legs
        } else {
            // Expiry settlement to winning bidder: debit `bid_key` directly.
            postings.push(CurrencyPosting {
                account_key: bid_key.clone(),
                delta: -sale_price,
            });
            listing.bid_escrow_legs.clone()
        };

        // Tax sink credit.
        let tax_sink_key = tax_key.clone();
        if let Some(tk) = tax_key {
            postings.push(CurrencyPosting {
                account_key: tk,
                delta: tax_burned,
            });
        }

        // Seller net payout credit (or payout-hold escrow).
        let (seller_legs, _) = split_legs_proportionally(&payment_legs, seller_net);
        let buyer_payment_legs: Vec<Value> = payment_legs
            .iter()
            .map(|leg| {
                json!({
                    "account_key": &leg.source_account_key,
                    "amount": leg.amount,
                })
            })
            .collect();
        let seller_payout_legs: Vec<Value> = seller_legs
            .iter()
            .map(|leg| {
                let sk = player_currency_account_key(
                    &listing.realm_id,
                    &seller_owner_str,
                    listing.seller_character_id.as_ref(),
                    &listing.currency_id,
                    leg.bucket,
                    leg.expires_at,
                );
                json!({
                    "account_key": sk,
                    "amount": leg.amount,
                })
            })
            .collect();
        let payout_escrow_key = payout_key.clone();
        let mut payout_legs_to_store = Vec::new();
        if seller_net > 0 {
            if let Some(pk) = payout_key {
                postings.push(CurrencyPosting {
                    account_key: pk,
                    delta: seller_net,
                });
                listing.payout_status = PayoutStatus::Held;
                listing.payout_amount = seller_net;
                payout_legs_to_store = seller_legs;
            } else {
                for leg in &seller_legs {
                    let sk = player_currency_account_key(
                        &listing.realm_id,
                        &seller_owner_str,
                        listing.seller_character_id.as_ref(),
                        &listing.currency_id,
                        leg.bucket,
                        leg.expires_at,
                    );
                    if !locked_accts.contains_key(&sk) {
                        return Err(TxFailure::Retryable(
                            "concurrent buyer bucket appeared during buyout settlement".to_string(),
                        ));
                    }
                    postings.push(CurrencyPosting {
                        account_key: sk,
                        delta: leg.amount,
                    });
                }
                listing.payout_status = PayoutStatus::Settled;
                listing.payout_hold_until = None;
                listing.payout_amount = seller_net;
            }
        } else {
            listing.payout_status = PayoutStatus::Settled;
            listing.payout_amount = 0;
        }

        // Refund refundable listing deposit back to seller.
        let deposit_refunded = listing.listing_deposit;
        if let Some(dk) = dep_key {
            postings.push(CurrencyPosting {
                account_key: dk,
                delta: -deposit_refunded,
            });
            for leg in &listing.deposit_escrow_legs {
                postings.push(CurrencyPosting {
                    account_key: leg.source_account_key.clone(),
                    delta: leg.amount,
                });
            }
        }

        self.apply_postings_on_locked_in_tx(
            tx,
            &listing.realm_id,
            tx_id,
            &[(listing.currency_id.clone(), postings)],
            &locked_accts,
            now,
        )
        .await?;

        // Update item ownership & clear auction lock.
        let upd_item = self.sql(
            "UPDATE {{S}}.item_instances \
             SET account_id = $2, character_id = $3, container_id = $4, \
                 lock_kind = NULL, lock_ref = NULL, lock_expires_at = NULL, version = version + 1 \
             WHERE instance_id = $1",
        );
        sqlx::query(&upd_item)
            .bind(item.instance_id.as_uuid())
            .bind(buyer_account.as_str())
            .bind(buyer_character.as_ref().map(CharacterId::as_str))
            .bind(buyer_receive_container.as_str())
            .execute(&mut **tx)
            .await?;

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

        let mut delivered = item;
        delivered.account_id = buyer_account.clone();
        delivered.character_id = buyer_character.clone();
        delivered.container_id = buyer_receive_container;
        delivered.lock = None;
        delivered.version += 1;

        // Record sales history + live orderbook snapshot BEFORE removing from CQRS projection!
        let (min_active_price, cheaper_count) = self
            .record_auction_sale_history_in_tx(
                tx,
                &listing,
                seller_subj,
                buyer_subj,
                sale_price,
                now,
            )
            .await?;

        self.delete_auction_projection_in_tx(tx, listing.listing_id)
            .await?;

        // Update escrow leg tables.
        self.replace_auction_escrow_legs_in_tx(tx, listing.listing_id, "bid", &[])
            .await?;
        self.replace_auction_escrow_legs_in_tx(tx, listing.listing_id, "deposit", &[])
            .await?;
        self.replace_auction_escrow_legs_in_tx(
            tx,
            listing.listing_id,
            "payout",
            &payout_legs_to_store,
        )
        .await?;

        let upd_listing = self.sql(
            "UPDATE {{S}}.auction_listings \
             SET highest_bidder_account_id = $2, highest_bidder_character_id = $3, \
                 highest_bid = $4, status = 'sold', payout_status = $5, \
                 payout_hold_until = $6, payout_amount = $7, closed_at = $8, version = version + 1 \
             WHERE listing_id = $1",
        );
        sqlx::query(&upd_listing)
            .bind(listing.listing_id.as_uuid())
            .bind(buyer_account.as_str())
            .bind(buyer_character.as_ref().map(CharacterId::as_str))
            .bind(sale_price)
            .bind(listing.payout_status.as_str())
            .bind(listing.payout_hold_until)
            .bind(listing.payout_amount)
            .bind(now)
            .execute(&mut **tx)
            .await?;

        listing.highest_bidder_account_id = Some(buyer_account.clone());
        listing.highest_bidder_character_id = buyer_character;
        listing.highest_bid = Some(sale_price);
        listing.status = AuctionStatus::Sold;
        listing.closed_at = Some(now);
        listing.bid_escrow_legs.clear();
        listing.deposit_escrow_legs.clear();
        listing.payout_escrow_legs = payout_legs_to_store;
        listing.version += 1;

        if let Some((prev_subj, amt)) = outbid_refunded_subj {
            self.append_event_in_tx(
                tx,
                &listing.realm_id,
                tx_id,
                corr,
                None,
                idempotency_key,
                Some(&prev_subj.to_string()),
                None,
                source,
                EventType::AuctionOutbidRefunded,
                Some("buyout_refund"),
                None,
                Some(json!({
                    "listing_id": listing.listing_id,
                    "refunded_subject_id": prev_subj,
                    "refunded_amount": amt,
                })),
                &[
                    EntityRef::new(EntityType::Listing, listing.listing_id.to_string()),
                    EntityRef::new(EntityType::Account, prev_subj.to_string()),
                ],
                now,
            )
            .await?;
        }

        let sale_ev = self
            .append_event_in_tx(
                tx,
                &listing.realm_id,
                tx_id,
                corr,
                None,
                idempotency_key,
                Some(&buyer_owner_str),
                delivered.character_id.as_ref(),
                source,
                event_type,
                None,
                None,
                Some(json!({
                    "listing": auction_event_snapshot(&listing, seller_subj, Some(buyer_subj)),
                    "sale_price": sale_price,
                    "unit_price": (sale_price / listing.quantity.max(1)).max(1),
                    "seller_subject_id": seller_subj,
                    "buyer_subject_id": buyer_subj,
                    "template_id": &listing.template_id,
                    "valuation_bucket": &listing.valuation_bucket,
                    "appraised_value": appraised_value,
                    "currency_id": &listing.currency_id,
                    "listing_created_at": listing.created_at,
                    "min_active_market_price": min_active_price,
                    "cheaper_active_count": cheaper_count,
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
                &[
                    EntityRef::new(EntityType::Listing, listing.listing_id.to_string()),
                    EntityRef::new(EntityType::Item, delivered.instance_id.to_string()),
                    EntityRef::new(EntityType::Account, seller_owner_str.clone()),
                    EntityRef::new(EntityType::Account, buyer_owner_str.clone()),
                ],
                now,
            )
            .await?;

        if payout_held {
            self.append_event_in_tx(
                tx,
                &listing.realm_id,
                tx_id,
                corr,
                Some(sale_ev),
                idempotency_key,
                Some(&seller_owner_str),
                listing.seller_character_id.as_ref(),
                source,
                EventType::AuctionPayoutHeld,
                None,
                None,
                Some(json!({
                    "listing_id": listing.listing_id,
                    "seller_subject_id": seller_subj,
                    "payout_amount": seller_net,
                    "payout_hold_until": listing.payout_hold_until,
                })),
                &[
                    EntityRef::new(EntityType::Listing, listing.listing_id.to_string()),
                    EntityRef::new(EntityType::Account, seller_owner_str.clone()),
                ],
                now,
            )
            .await?;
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

impl PlayerOps<'_> {
    /// Posts a new escrow-backed auction listing, locking the item and escrowing any deposit.
    pub async fn create_auction(
        &self,
        request: &PostAuctionRequest,
        idempotency_key: &IdempotencyKey,
    ) -> Result<AuctionListing> {
        let payload = serde_json::to_value(request).map_err(|e| EconomyError::Internal {
            message: format!("failed to encode post_auction request: {e}"),
        })?;
        self.engine
            .run_idempotent_player_op(
                "create_auction",
                &request.realm_id,
                idempotency_key,
                &payload,
                &request.seller_account_id,
                Some(EntityType::Item),
                Some(request.instance_id.to_string()),
                |mut tx, now, tx_id, corr| async move {
                    let bucket_tag = request.validate(now)?;
                    self.engine
                        .check_auctions_open_in_tx(&mut tx, &request.realm_id)
                        .await?;
                    self.engine
                        .check_breakers_in_tx(
                            &mut tx,
                            &request.realm_id,
                            false,
                            &[&request.seller_account_id],
                            &[],
                        )
                        .await?;

                    // Advisory lock on seller listing cap so concurrent postings cannot bypass max cap!
                    let cap_purpose = format!(
                        "active_listing_cap:{}:{}",
                        request.realm_id, request.seller_account_id
                    );
                    sqlx::query("SELECT pg_advisory_xact_lock($1)")
                        .bind(advisory_lock_key(&self.engine.config.schema, &cap_purpose))
                        .execute(&mut *tx)
                        .await?;

                    let active_cnt: i64 = sqlx::query_scalar(&self.engine.sql(
                        "SELECT COUNT(*)::BIGINT FROM {{S}}.auction_listings \
                         WHERE realm_id = $1 AND seller_account_id = $2 AND status = 'active'",
                    ))
                    .bind(request.realm_id.as_str())
                    .bind(request.seller_account_id.as_str())
                    .fetch_one(&mut *tx)
                    .await?;
                    if active_cnt >= self.engine.config.max_active_listings_per_account {
                        return Err(TxFailure::Domain(EconomyError::CapExceeded {
                            cap: "max_active_listings".to_string(),
                            limit: self.engine.config.max_active_listings_per_account,
                            current: active_cnt + 1,
                        }));
                    }

                    // Lock item instance (strict order: item -> currency).
                    let mut items = self
                        .engine
                        .lock_items_ordered_in_tx(&mut tx, &request.realm_id, &[request.instance_id])
                        .await?;
                    let item = items.remove(&request.instance_id).ok_or_else(|| {
                        EconomyError::NotFound {
                            entity_type: "item".to_string(),
                            entity_id: request.instance_id.to_string(),
                        }
                    })?;
                    if item.account_id != request.seller_account_id {
                        return Err(TxFailure::Domain(EconomyError::UnauthorizedOwner {
                            entity_id: item.instance_id.to_string(),
                            expected_account: item.account_id.to_string(),
                            actual_account: request.seller_account_id.to_string(),
                        }));
                    }
                    self.engine
                        .check_breakers_in_tx(
                            &mut tx,
                            &request.realm_id,
                            false,
                            &[],
                            &[&item.template_id],
                        )
                        .await?;
                    item.ensure_unlocked(now)?;

                    let rule = self
                        .engine
                        .load_template_rule_in_tx(&mut tx, &request.realm_id, &item.template_id)
                        .await?;
                    let dummy_buyer = AccountId::new("__auction_market__")?;
                    validate_transfer_binding(&item, &dummy_buyer, None, rule.as_ref())?;

                    let seller_subj = self
                        .engine
                        .ensure_subject_in_tx(
                            &mut tx,
                            &request.realm_id,
                            &request.seller_account_id,
                            now,
                        )
                        .await?;
                    let seller_owner_str = seller_subj.to_string();
                    let listing_id = ListingId::new_v7(now);

                    // Escrow refundable listing deposit if > 0.
                    let mut deposit_legs = Vec::new();
                    if request.listing_deposit > 0 {
                        let dep_key = escrow_auction_deposit_account_key(
                            &request.realm_id,
                            listing_id,
                            &request.currency_id,
                        );
                        self.engine
                            .ensure_currency_account_in_tx(
                                &mut tx,
                                &dep_key,
                                &request.realm_id,
                                "escrow",
                                None,
                                &request.currency_id,
                                CurrencyBucket::Free,
                                None,
                                false,
                            )
                            .await?;
                        let mut keys_to_lock: BTreeSet<String> =
                            BTreeSet::from([dep_key.clone()]);
                        let find_sql = self.engine.sql(
                            "SELECT account_key FROM {{S}}.currency_accounts \
                             WHERE realm_id = $1 AND account_id = $2 \
                               AND character_id IS NOT DISTINCT FROM $3 AND currency_id = $4",
                        );
                        for r in sqlx::query(&find_sql)
                            .bind(request.realm_id.as_str())
                            .bind(&seller_owner_str)
                            .bind(request.seller_character_id.as_ref().map(CharacterId::as_str))
                            .bind(request.currency_id.as_str())
                            .fetch_all(&mut *tx)
                            .await?
                        {
                            keys_to_lock.insert(r.try_get("account_key")?);
                        }
                        let sorted_keys: Vec<String> = keys_to_lock.into_iter().collect();
                        let lock_sql = self.engine.sql(
                            "SELECT account_key, realm_id, account_id, character_id, currency_id, bucket, \
                                    expires_at, balance, allow_negative, version \
                             FROM {{S}}.currency_accounts \
                             WHERE account_key = ANY($1) ORDER BY account_key ASC FOR UPDATE",
                        );
                        let mut locked_accts = BTreeMap::new();
                        for r in sqlx::query(&lock_sql)
                            .bind(&sorted_keys)
                            .fetch_all(&mut *tx)
                            .await?
                        {
                            let acc = decode_currency_row(&r)?;
                            locked_accts.insert(acc.account_key.clone(), acc);
                        }
                        let seller_accts: Vec<CurrencyAccount> = locked_accts
                            .values()
                            .filter(|a| {
                                a.account_id.as_str() == seller_owner_str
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
                            .apply_postings_on_locked_in_tx(
                                &mut tx,
                                &request.realm_id,
                                tx_id,
                                &[(request.currency_id.clone(), postings)],
                                &locked_accts,
                                now,
                            )
                            .await?;
                    }

                    self.engine
                        .emit_lazy_unlock_if_expired_in_tx(
                            &mut tx, &item, seller_subj, tx_id, corr, now,
                        )
                        .await?;

                    let lock_item_sql = self.engine.sql(
                        "UPDATE {{S}}.item_instances \
                         SET lock_kind = $2, lock_ref = $3, lock_expires_at = NULL, version = version + 1 \
                         WHERE instance_id = $1",
                    );
                    sqlx::query(&lock_item_sql)
                        .bind(item.instance_id.as_uuid())
                        .bind(LockKind::Auction.to_db_str())
                        .bind(listing_id.to_string())
                        .execute(&mut *tx)
                        .await?;

                    let ins_listing = self.engine.sql(
                        "INSERT INTO {{S}}.auction_listings \
                         (listing_id, realm_id, seller_account_id, seller_character_id, instance_id, \
                          template_id, valuation_bucket, quantity, metadata, currency_id, \
                          starting_bid, min_increment, buyout_price, listing_deposit, tax_bps, \
                          extend_on_late_bid_secs, status, payout_status, payout_amount, version, \
                          created_at, expires_at) \
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, \
                                 $16, 'active', 'none', 0, 1, $17, $18)",
                    );
                    sqlx::query(&ins_listing)
                        .bind(listing_id.as_uuid())
                        .bind(request.realm_id.as_str())
                        .bind(request.seller_account_id.as_str())
                        .bind(request.seller_character_id.as_ref().map(CharacterId::as_str))
                        .bind(item.instance_id.as_uuid())
                        .bind(item.template_id.as_str())
                        .bind(&bucket_tag)
                        .bind(item.quantity)
                        .bind(&item.metadata)
                        .bind(request.currency_id.as_str())
                        .bind(request.starting_bid)
                        .bind(request.min_increment)
                        .bind(request.buyout_price)
                        .bind(request.listing_deposit)
                        .bind(request.tax_bps)
                        .bind(request.extend_on_late_bid_secs)
                        .bind(now)
                        .bind(request.expires_at)
                        .execute(&mut *tx)
                        .await?;

                    self.engine
                        .replace_auction_escrow_legs_in_tx(
                            &mut tx,
                            listing_id,
                            "deposit",
                            &deposit_legs,
                        )
                        .await?;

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

                    self.engine
                        .upsert_auction_projection_in_tx(&mut tx, &listing)
                        .await?;

                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            &request.realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(&seller_owner_str),
                            request.seller_character_id.as_ref(),
                            EventSource::PlayerRpc,
                            EventType::AuctionPosted,
                            None,
                            None,
                            Some(auction_event_snapshot(&listing, seller_subj, None)),
                            &[
                                EntityRef::new(EntityType::Listing, listing_id.to_string()),
                                EntityRef::new(EntityType::Item, listing.instance_id.to_string()),
                                EntityRef::new(EntityType::Account, seller_owner_str.clone()),
                            ],
                            now,
                        )
                        .await?;

                    Ok((tx, listing))
                },
            )
            .await
    }

    /// Places a bid on an active listing, atomically escrowing the new bidder's currency,
    /// refunding any outbid previous bidder's exact buckets in canonical lock order,
    /// and extending the deadline if soft-close anti-sniping triggers.
    #[allow(clippy::too_many_arguments)]
    pub async fn place_bid(
        &self,
        realm_id: &RealmId,
        listing_id: ListingId,
        bidder_account: &AccountId,
        bidder_character: Option<&CharacterId>,
        receive_container: &ContainerId,
        bid_amount: i64,
        priority: SpendPriority,
        idempotency_key: &IdempotencyKey,
    ) -> Result<AuctionBidResult> {
        let payload = json!({
            "realm_id": realm_id, "listing_id": listing_id, "bidder": bidder_account,
            "bidder_char": bidder_character, "recv": receive_container,
            "bid_amount": bid_amount, "priority": priority
        });
        self.engine
            .run_idempotent_player_op(
                "place_bid",
                realm_id,
                idempotency_key,
                &payload,
                bidder_account,
                Some(EntityType::Listing),
                Some(listing_id.to_string()),
                |mut tx, now, tx_id, corr| async move {
                    self.engine
                        .check_auctions_open_in_tx(&mut tx, realm_id)
                        .await?;
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, false, &[bidder_account], &[])
                        .await?;

                    // 1. Lock auction listing FIRST (`FOR UPDATE`).
                    let mut listing = self
                        .engine
                        .lock_auction_in_tx(&mut tx, realm_id, listing_id)
                        .await?;
                    listing.ensure_active_and_live(now, "place_bid")?;
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, false, &[], &[&listing.template_id])
                        .await?;

                    if &listing.seller_account_id == bidder_account {
                        return Err(TxFailure::Domain(EconomyError::InvalidInput {
                            field: "bidder_account".to_string(),
                            reason: "seller cannot bid on their own listing".to_string(),
                        }));
                    }
                    let min_required = listing.minimum_next_bid()?;
                    if bid_amount < min_required {
                        return Err(TxFailure::Domain(EconomyError::BidTooLow {
                            listing_id,
                            min_required,
                            offered: bid_amount,
                        }));
                    }

                    let bidder_subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, bidder_account, now)
                        .await?;
                    let bidder_owner_str = bidder_subj.to_string();
                    let seller_subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, &listing.seller_account_id, now)
                        .await?;
                    let prev_bidder_subj = match &listing.highest_bidder_account_id {
                        Some(acc) => Some(
                            self.engine
                                .ensure_subject_in_tx(&mut tx, realm_id, acc, now)
                                .await?,
                        ),
                        None => None,
                    };

                    let bid_key = escrow_auction_bid_account_key(
                        realm_id,
                        listing_id,
                        &listing.currency_id,
                    );
                    self.engine
                        .ensure_currency_account_in_tx(
                            &mut tx,
                            &bid_key,
                            realm_id,
                            "escrow",
                            None,
                            &listing.currency_id,
                            CurrencyBucket::Free,
                            None,
                            false,
                        )
                        .await?;

                    // 2. Lock ALL involved currency accounts (bid_key + previous bidder legs + new bidder accounts)
                    // in ONE canonical ascending `ORDER BY account_key ASC FOR UPDATE` pass!
                    let mut keys_to_lock: BTreeSet<String> = BTreeSet::from([bid_key.clone()]);
                    for leg in &listing.bid_escrow_legs {
                        keys_to_lock.insert(leg.source_account_key.clone());
                    }
                    let find_sql = self.engine.sql(
                        "SELECT account_key FROM {{S}}.currency_accounts \
                         WHERE realm_id = $1 AND account_id = $2 \
                           AND character_id IS NOT DISTINCT FROM $3 AND currency_id = $4",
                    );
                    for r in sqlx::query(&find_sql)
                        .bind(realm_id.as_str())
                        .bind(&bidder_owner_str)
                        .bind(bidder_character.map(CharacterId::as_str))
                        .bind(listing.currency_id.as_str())
                        .fetch_all(&mut *tx)
                        .await?
                    {
                        keys_to_lock.insert(r.try_get("account_key")?);
                    }

                    let sorted_keys: Vec<String> = keys_to_lock.into_iter().collect();
                    let lock_sql = self.engine.sql(
                        "SELECT account_key, realm_id, account_id, character_id, currency_id, bucket, \
                                expires_at, balance, allow_negative, version \
                         FROM {{S}}.currency_accounts \
                         WHERE account_key = ANY($1) ORDER BY account_key ASC FOR UPDATE",
                    );
                    let mut locked_accts = BTreeMap::new();
                    for r in sqlx::query(&lock_sql)
                        .bind(&sorted_keys)
                        .fetch_all(&mut *tx)
                        .await?
                    {
                        let acc = decode_currency_row(&r)?;
                        locked_accts.insert(acc.account_key.clone(), acc);
                    }

                    let prev_bid_amt = listing.highest_bid.unwrap_or(0);
                    let mut refund_credits: BTreeMap<String, i64> = BTreeMap::new();
                    for leg in &listing.bid_escrow_legs {
                        *refund_credits
                            .entry(leg.source_account_key.clone())
                            .or_insert(0) += leg.amount;
                    }

                    let bidder_accts: Vec<CurrencyAccount> = locked_accts
                        .values()
                        .filter(|a| {
                            a.account_id.as_str() == bidder_owner_str
                                && a.character_id.as_ref() == bidder_character
                                && a.currency_id == listing.currency_id
                        })
                        .map(|a| {
                            let mut c = a.clone();
                            if let Some(&cr) = refund_credits.get(&c.account_key) {
                                c.balance = c.balance.saturating_add(cr);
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
                        for leg in &listing.bid_escrow_legs {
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
                        .apply_postings_on_locked_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            &[(listing.currency_id.clone(), postings.clone())],
                            &locked_accts,
                            now,
                        )
                        .await?;

                    let old_expires_at = listing.expires_at;
                    let soft_close_extended = listing.maybe_extend_soft_close(now);
                    listing.highest_bidder_account_id = Some(bidder_account.clone());
                    listing.highest_bidder_character_id = bidder_character.cloned();
                    listing.highest_bidder_receive_container = Some(receive_container.clone());
                    listing.highest_bid = Some(bid_amount);
                    listing.bid_escrow_legs = new_legs.clone();
                    listing.version += 1;

                    let upd_sql = self.engine.sql(
                        "UPDATE {{S}}.auction_listings \
                         SET highest_bidder_account_id = $2, highest_bidder_character_id = $3, \
                             highest_bidder_receive_container = $4, highest_bid = $5, \
                             expires_at = $6, version = version + 1 \
                         WHERE listing_id = $1",
                    );
                    sqlx::query(&upd_sql)
                        .bind(listing_id.as_uuid())
                        .bind(bidder_account.as_str())
                        .bind(bidder_character.map(CharacterId::as_str))
                        .bind(receive_container.as_str())
                        .bind(bid_amount)
                        .bind(listing.expires_at)
                        .execute(&mut *tx)
                        .await?;

                    self.engine
                        .replace_auction_escrow_legs_in_tx(&mut tx, listing_id, "bid", &new_legs)
                        .await?;
                    self.engine
                        .upsert_auction_projection_in_tx(&mut tx, &listing)
                        .await?;

                    let bid_ev = self
                        .engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(&bidder_owner_str),
                            bidder_character,
                            EventSource::PlayerRpc,
                            EventType::AuctionBidPlaced,
                            None,
                            None,
                            Some(auction_event_snapshot(&listing, seller_subj, Some(bidder_subj))),
                            &[
                                EntityRef::new(EntityType::Listing, listing_id.to_string()),
                                EntityRef::new(EntityType::Account, bidder_owner_str.clone()),
                                EntityRef::new(EntityType::Account, seller_subj.to_string()),
                            ],
                            now,
                        )
                        .await?;

                    if let Some(prev_subj) = prev_bidder_subj
                        && prev_bid_amt > 0
                    {
                        self.engine
                            .append_event_in_tx(
                                &mut tx,
                                realm_id,
                                tx_id,
                                corr,
                                Some(bid_ev),
                                Some(idempotency_key),
                                Some(&prev_subj.to_string()),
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
                                &[
                                    EntityRef::new(EntityType::Listing, listing_id.to_string()),
                                    EntityRef::new(EntityType::Account, prev_subj.to_string()),
                                ],
                                now,
                            )
                            .await?;
                    }

                    if soft_close_extended {
                        self.engine
                            .append_event_in_tx(
                                &mut tx,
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
                                &[EntityRef::new(EntityType::Listing, listing_id.to_string())],
                                now,
                            )
                            .await?;
                    }

                    Ok((
                        tx,
                        AuctionBidResult {
                            listing,
                            postings,
                            soft_close_extended,
                        },
                    ))
                },
            )
            .await
    }

    /// Instantly buys out an active auction listing at `buyout_price`.
    #[allow(clippy::too_many_arguments)]
    pub async fn buyout_auction(
        &self,
        realm_id: &RealmId,
        listing_id: ListingId,
        buyer_account: &AccountId,
        buyer_character: Option<&CharacterId>,
        receive_container: &ContainerId,
        priority: SpendPriority,
        idempotency_key: &IdempotencyKey,
    ) -> Result<AuctionSettlementResult> {
        let payload = json!({
            "realm_id": realm_id, "listing_id": listing_id, "buyer": buyer_account,
            "buyer_char": buyer_character, "recv": receive_container, "priority": priority
        });
        self.engine
            .run_idempotent_player_op(
                "buyout_auction",
                realm_id,
                idempotency_key,
                &payload,
                buyer_account,
                Some(EntityType::Listing),
                Some(listing_id.to_string()),
                |mut tx, now, tx_id, corr| async move {
                    self.engine
                        .check_auctions_open_in_tx(&mut tx, realm_id)
                        .await?;
                    self.engine
                        .check_breakers_in_tx(&mut tx, realm_id, false, &[buyer_account], &[])
                        .await?;

                    let listing = self
                        .engine
                        .lock_auction_in_tx(&mut tx, realm_id, listing_id)
                        .await?;
                    listing.ensure_active_and_live(now, "buyout_auction")?;
                    self.engine
                        .check_breakers_in_tx(
                            &mut tx,
                            realm_id,
                            false,
                            &[],
                            &[&listing.template_id],
                        )
                        .await?;

                    if &listing.seller_account_id == buyer_account {
                        return Err(TxFailure::Domain(EconomyError::InvalidInput {
                            field: "buyer_account".to_string(),
                            reason: "seller cannot buy out their own listing".to_string(),
                        }));
                    }
                    let buyout_price =
                        listing
                            .buyout_price
                            .ok_or_else(|| EconomyError::InvalidInput {
                                field: "buyout_price".to_string(),
                                reason: "listing does not allow instant buyout".to_string(),
                            })?;

                    let res = self
                        .engine
                        .settle_auction_sold_in_tx(
                            &mut tx,
                            listing,
                            buyer_account,
                            buyer_character.cloned(),
                            receive_container.clone(),
                            buyout_price,
                            Some(priority),
                            EventType::AuctionBuyout,
                            EventSource::PlayerRpc,
                            Some(idempotency_key),
                            tx_id,
                            corr,
                            now,
                        )
                        .await?;
                    Ok((tx, res))
                },
            )
            .await
    }

    /// Lock-free Prepare step for Python/JS pre-commit auction buyout validation.
    pub async fn prepare_auction_buyout(
        &self,
        realm_id: &RealmId,
        listing_id: ListingId,
        buyer_account_id: AccountId,
        buyer_character_id: Option<CharacterId>,
        receive_container: ContainerId,
    ) -> Result<PreparedAuctionBuyoutToken> {
        let now = self.engine.current_now().await?;
        let listing = self
            .get_auction(realm_id, listing_id)
            .await?
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "listing".to_string(),
                entity_id: listing_id.to_string(),
            })?;
        listing.ensure_active_and_live(now, "prepare_auction_buyout")?;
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
        let item = self
            .get_item(realm_id, listing.instance_id)
            .await?
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "item".to_string(),
                entity_id: listing.instance_id.to_string(),
            })?;
        Ok(PreparedAuctionBuyoutToken {
            token_id: PreparedTokenId::new_v7(now),
            realm_id: realm_id.clone(),
            listing_id,
            expected_listing_version: listing.version,
            expected_item_version: item.version,
            expected_buyout_price,
            buyer_account_id,
            buyer_character_id,
            receive_container,
            issued_at: now,
            expires_at: now + self.engine.config.prepared_token_ttl,
        })
    }

    /// Re-verifies listing & item versions inside the locked DB transaction and commits buyout.
    pub async fn commit_prepared_auction_buyout(
        &self,
        token: &PreparedAuctionBuyoutToken,
        priority: SpendPriority,
        idempotency_key: &IdempotencyKey,
    ) -> Result<AuctionSettlementResult> {
        let payload = json!({ "token": token, "priority": priority });
        self.engine
            .run_idempotent_player_op(
                "commit_prepared_auction_buyout",
                &token.realm_id,
                idempotency_key,
                &payload,
                &token.buyer_account_id,
                Some(EntityType::Listing),
                Some(token.listing_id.to_string()),
                |mut tx, now, tx_id, corr| async move {
                    token.ensure_valid_at(now)?;
                    self.engine
                        .check_auctions_open_in_tx(&mut tx, &token.realm_id)
                        .await?;
                    self.engine
                        .check_breakers_in_tx(
                            &mut tx,
                            &token.realm_id,
                            false,
                            &[&token.buyer_account_id],
                            &[],
                        )
                        .await?;

                    let listing = self
                        .engine
                        .lock_auction_in_tx(&mut tx, &token.realm_id, token.listing_id)
                        .await?;
                    listing.ensure_active_and_live(now, "commit_prepared_auction_buyout")?;
                    self.engine
                        .check_breakers_in_tx(
                            &mut tx,
                            &token.realm_id,
                            false,
                            &[],
                            &[&listing.template_id],
                        )
                        .await?;
                    if listing.seller_account_id == token.buyer_account_id {
                        return Err(TxFailure::Domain(EconomyError::InvalidInput {
                            field: "buyer_account".to_string(),
                            reason: "seller cannot buy out their own listing".to_string(),
                        }));
                    }
                    if listing.version != token.expected_listing_version {
                        return Err(TxFailure::Domain(EconomyError::StaleVersion {
                            entity_id: token.listing_id.to_string(),
                            expected: token.expected_listing_version,
                            actual: listing.version,
                        }));
                    }
                    let items = self
                        .engine
                        .lock_items_ordered_in_tx(&mut tx, &token.realm_id, &[listing.instance_id])
                        .await?;
                    let item =
                        items
                            .get(&listing.instance_id)
                            .ok_or_else(|| EconomyError::NotFound {
                                entity_type: "item".to_string(),
                                entity_id: listing.instance_id.to_string(),
                            })?;
                    if item.version != token.expected_item_version {
                        return Err(TxFailure::Domain(EconomyError::StaleVersion {
                            entity_id: item.instance_id.to_string(),
                            expected: token.expected_item_version,
                            actual: item.version,
                        }));
                    }

                    let res = self
                        .engine
                        .settle_auction_sold_in_tx(
                            &mut tx,
                            listing,
                            &token.buyer_account_id,
                            token.buyer_character_id.clone(),
                            token.receive_container.clone(),
                            token.expected_buyout_price,
                            Some(priority),
                            EventType::AuctionBuyout,
                            EventSource::PlayerRpc,
                            Some(idempotency_key),
                            tx_id,
                            corr,
                            now,
                        )
                        .await?;
                    Ok((tx, res))
                },
            )
            .await
    }

    /// Cancels an active listing with zero bids, unlocking the item and forfeiting any deposit.
    pub async fn cancel_auction(
        &self,
        realm_id: &RealmId,
        listing_id: ListingId,
        seller_account: &AccountId,
        idempotency_key: &IdempotencyKey,
    ) -> Result<AuctionListing> {
        let payload = json!({
            "realm_id": realm_id, "listing_id": listing_id, "seller": seller_account
        });
        self.engine
            .run_idempotent_player_op(
                "cancel_auction",
                realm_id,
                idempotency_key,
                &payload,
                seller_account,
                Some(EntityType::Listing),
                Some(listing_id.to_string()),
                |mut tx, now, tx_id, corr| async move {
                    let mut listing = self
                        .engine
                        .lock_auction_in_tx(&mut tx, realm_id, listing_id)
                        .await?;
                    listing.ensure_active_and_live(now, "cancel_auction")?;
                    if &listing.seller_account_id != seller_account {
                        return Err(TxFailure::Domain(EconomyError::UnauthorizedOwner {
                            entity_id: listing_id.to_string(),
                            expected_account: listing.seller_account_id.to_string(),
                            actual_account: seller_account.to_string(),
                        }));
                    }
                    if listing.highest_bid.is_some() {
                        return Err(TxFailure::Domain(EconomyError::InvalidAuctionState {
                            listing_id,
                            state: listing.status,
                            action: "cancel_auction_with_bids".to_string(),
                        }));
                    }

                    let _ = self
                        .engine
                        .lock_items_ordered_in_tx(&mut tx, realm_id, &[listing.instance_id])
                        .await?;

                    if listing.listing_deposit > 0 {
                        let dep_key = escrow_auction_deposit_account_key(
                            realm_id,
                            listing_id,
                            &listing.currency_id,
                        );
                        let sink_key = system_sink_stripe(
                            realm_id,
                            "auction_deposit_forfeit",
                            &listing.currency_id,
                            rand::rng().random(),
                        );
                        self.engine
                            .ensure_currency_account_in_tx(
                                &mut tx,
                                &sink_key,
                                realm_id,
                                "system",
                                None,
                                &listing.currency_id,
                                CurrencyBucket::Free,
                                None,
                                true,
                            )
                            .await?;
                        self.engine
                            .apply_postings_in_tx(
                                &mut tx,
                                realm_id,
                                &listing.currency_id,
                                tx_id,
                                &[
                                    CurrencyPosting {
                                        account_key: dep_key,
                                        delta: -listing.listing_deposit,
                                    },
                                    CurrencyPosting {
                                        account_key: sink_key,
                                        delta: listing.listing_deposit,
                                    },
                                ],
                                now,
                            )
                            .await?;
                        self.engine
                            .replace_auction_escrow_legs_in_tx(&mut tx, listing_id, "deposit", &[])
                            .await?;
                        listing.deposit_escrow_legs.clear();
                    }

                    let unlock = self.engine.sql(
                        "UPDATE {{S}}.item_instances \
                         SET lock_kind = NULL, lock_ref = NULL, lock_expires_at = NULL, version = version + 1 \
                         WHERE instance_id = $1",
                    );
                    sqlx::query(&unlock)
                        .bind(listing.instance_id.as_uuid())
                        .execute(&mut *tx)
                        .await?;

                    let upd = self.engine.sql(
                        "UPDATE {{S}}.auction_listings \
                         SET status = 'cancelled', closed_at = $2, version = version + 1 \
                         WHERE listing_id = $1",
                    );
                    sqlx::query(&upd)
                        .bind(listing_id.as_uuid())
                        .bind(now)
                        .execute(&mut *tx)
                        .await?;

                    self.engine
                        .delete_auction_projection_in_tx(&mut tx, listing_id)
                        .await?;

                    listing.status = AuctionStatus::Cancelled;
                    listing.closed_at = Some(now);
                    listing.version += 1;

                    let seller_subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, seller_account, now)
                        .await?;
                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(&seller_subj.to_string()),
                            listing.seller_character_id.as_ref(),
                            EventSource::PlayerRpc,
                            EventType::AuctionCancelled,
                            None,
                            None,
                            Some(auction_event_snapshot(&listing, seller_subj, None)),
                            &[
                                EntityRef::new(EntityType::Listing, listing_id.to_string()),
                                EntityRef::new(EntityType::Item, listing.instance_id.to_string()),
                                EntityRef::new(EntityType::Account, seller_subj.to_string()),
                            ],
                            now,
                        )
                        .await?;

                    Ok((tx, listing))
                },
            )
            .await
    }

    /// Reads an auction listing by ID.
    pub async fn get_auction(
        &self,
        realm_id: &RealmId,
        listing_id: ListingId,
    ) -> Result<Option<AuctionListing>> {
        let mut tx = self.engine.pool.begin().await.map_err(map_sqlx_error)?;
        let sql = self.engine.sql(
            "SELECT listing_id, realm_id, seller_account_id, seller_character_id, instance_id, \
                    template_id, valuation_bucket, quantity, metadata, currency_id, \
                    starting_bid, min_increment, buyout_price, listing_deposit, tax_bps, \
                    extend_on_late_bid_secs, highest_bidder_account_id, highest_bidder_character_id, \
                    highest_bidder_receive_container, highest_bid, status, payout_status, \
                    payout_hold_until, payout_amount, version, created_at, expires_at, closed_at \
             FROM {{S}}.auction_listings \
             WHERE realm_id = $1 AND listing_id = $2",
        );
        let opt = sqlx::query(&sql)
            .bind(realm_id.as_str())
            .bind(listing_id.as_uuid())
            .fetch_optional(&mut *tx)
            .await
            .map_err(map_sqlx_error)?;
        let res = match opt {
            Some(row) => Some(
                self.engine
                    .hydrate_auction_in_tx(&mut tx, &row)
                    .await
                    .map_err(|f| match f {
                        TxFailure::Domain(e) => e,
                        TxFailure::Retryable(m) => EconomyError::Internal { message: m },
                    })?,
            ),
            None => None,
        };
        tx.commit().await.map_err(map_sqlx_error)?;
        Ok(res)
    }

    /// CQRS read-path search querying `auction_search_projection` without locking hot `auction_listings` rows.
    pub async fn search_auctions(
        &self,
        filter: &AuctionSearchFilter,
    ) -> Result<Vec<AuctionSearchRow>> {
        let now = self.engine.current_now().await?;
        let cap = i64::try_from(filter.limit.clamp(1, 200)).unwrap_or(50);
        let sql = self.engine.sql(
            "SELECT listing_id, realm_id, template_id, valuation_bucket, quantity, currency_id, \
                    current_price, buyout_price, expires_at, metadata \
             FROM {{S}}.auction_search_projection \
             WHERE realm_id = $1 \
               AND expires_at > $2 \
               AND ($3::TEXT IS NULL OR template_id = $3) \
               AND ($4::TEXT IS NULL OR valuation_bucket = $4) \
               AND ($5::TEXT IS NULL OR currency_id = $5) \
               AND ($6::BIGINT IS NULL OR (buyout_price IS NOT NULL AND buyout_price <= $6)) \
               AND ($7::JSONB IS NULL OR metadata @> $7) \
             ORDER BY current_price ASC, expires_at ASC, listing_id ASC \
             LIMIT $8",
        );
        let rows = sqlx::query(&sql)
            .bind(filter.realm_id.as_str())
            .bind(now)
            .bind(filter.template_id.as_ref().map(TemplateId::as_str))
            .bind(filter.valuation_bucket.as_deref())
            .bind(filter.currency_id.as_ref().map(CurrencyId::as_str))
            .bind(filter.max_buyout_price)
            .bind(filter.metadata_contains.as_ref())
            .bind(cap)
            .fetch_all(&self.engine.pool)
            .await
            .map_err(map_sqlx_error)?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push(AuctionSearchRow {
                listing_id: ListingId::from_uuid(r.try_get("listing_id").map_err(map_sqlx_error)?),
                realm_id: RealmId::new(
                    r.try_get::<String, _>("realm_id").map_err(map_sqlx_error)?,
                )?,
                template_id: TemplateId::new(
                    r.try_get::<String, _>("template_id")
                        .map_err(map_sqlx_error)?,
                )?,
                valuation_bucket: r.try_get("valuation_bucket").map_err(map_sqlx_error)?,
                quantity: r.try_get("quantity").map_err(map_sqlx_error)?,
                currency_id: CurrencyId::new(
                    r.try_get::<String, _>("currency_id")
                        .map_err(map_sqlx_error)?,
                )?,
                current_price: r.try_get("current_price").map_err(map_sqlx_error)?,
                buyout_price: r.try_get("buyout_price").map_err(map_sqlx_error)?,
                expires_at: r.try_get("expires_at").map_err(map_sqlx_error)?,
                metadata: r.try_get("metadata").map_err(map_sqlx_error)?,
            });
        }
        Ok(out)
    }
}

impl AdminOps<'_> {
    /// Places a Delayed Payout Hold on an active or sold auction listing (called by `trademaster-risk`
    /// or LiveOps GMs when high/critical RMT risk is detected).
    pub async fn set_auction_payout_hold(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        listing_id: ListingId,
        hold_until: DateTime<Utc>,
    ) -> Result<AuctionListing> {
        let corr = self.engine.new_correlation_id();
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_tx().await?;
                let mut listing = self
                    .engine
                    .lock_auction_in_tx(&mut tx, realm_id, listing_id)
                    .await?;
                let upd = self.engine.sql(
                    "UPDATE {{S}}.auction_listings \
                     SET payout_hold_until = $2, version = version + 1 \
                     WHERE listing_id = $1",
                );
                sqlx::query(&upd)
                    .bind(listing_id.as_uuid())
                    .bind(hold_until)
                    .execute(&mut *tx)
                    .await?;
                listing.payout_hold_until = Some(hold_until);
                listing.version += 1;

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
                        EventSource::RiskEngine,
                        EventType::AuctionPayoutHeld,
                        Some(&ctx.reason),
                        None,
                        Some(json!({ "listing_id": listing_id, "payout_hold_until": hold_until })),
                        &[EntityRef::new(EntityType::Listing, listing_id.to_string())],
                        now,
                    )
                    .await?;
                tx.commit().await?;
                Ok(listing)
            })
            .await
    }
}

impl SweeperOps<'_> {
    /// Settles up to `batch_size` overdue active auction listings (`LIMIT 1 FOR UPDATE SKIP LOCKED`
    /// per short transaction so concurrent sweepers never deadlock or invert lock ordering).
    pub async fn sweep_expired_auctions(&self, batch_size: i64) -> Result<usize> {
        let limit = usize::try_from(batch_size.max(1)).unwrap_or(1);
        let mut settled_total = 0usize;

        for _ in 0..limit {
            let corr = self.engine.new_correlation_id();
            let did_one = self
                .engine
                .execute_with_retries(|_| async move {
                    let (mut tx, now) = self.engine.begin_tx().await?;
                    let sel = self.engine.sql(
                        "SELECT listing_id, realm_id, seller_account_id, seller_character_id, instance_id, \
                                template_id, valuation_bucket, quantity, metadata, currency_id, \
                                starting_bid, min_increment, buyout_price, listing_deposit, tax_bps, \
                                extend_on_late_bid_secs, highest_bidder_account_id, highest_bidder_character_id, \
                                highest_bidder_receive_container, highest_bid, status, payout_status, \
                                payout_hold_until, payout_amount, version, created_at, expires_at, closed_at \
                         FROM {{S}}.auction_listings \
                         WHERE status = 'active' AND expires_at <= $1 \
                         ORDER BY listing_id ASC \
                         FOR UPDATE SKIP LOCKED \
                         LIMIT 1",
                    );
                    let Some(row) = sqlx::query(&sel).bind(now).fetch_optional(&mut *tx).await?
                    else {
                        tx.commit().await?;
                        return Ok(false);
                    };

                    let mut listing = self.engine.hydrate_auction_in_tx(&mut tx, &row).await?;
                    let tx_id = TxId::new_v7(now);

                    if let (Some(winner), Some(winning_bid)) = (
                        listing.highest_bidder_account_id.clone(),
                        listing.highest_bid,
                    ) {
                        let recv = listing
                            .highest_bidder_receive_container
                            .clone()
                            .unwrap_or_else(|| {
                                self.engine.config.default_trade_receive_container.clone()
                            });
                        let winner_char = listing.highest_bidder_character_id.clone();
                        self.engine
                            .settle_auction_sold_in_tx(
                                &mut tx,
                                listing,
                                &winner,
                                winner_char,
                                recv,
                                winning_bid,
                                None,
                                EventType::AuctionExpired,
                                EventSource::ExpirySweeper,
                                None,
                                tx_id,
                                corr,
                                now,
                            )
                            .await?;
                    } else {
                        // Zero bids: unlock item and forfeit listing deposit to striped sink.
                        let _ = self
                            .engine
                            .lock_items_ordered_in_tx(
                                &mut tx,
                                &listing.realm_id,
                                &[listing.instance_id],
                            )
                            .await?;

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
                                rand::rng().random(),
                            );
                            self.engine
                                .ensure_currency_account_in_tx(
                                    &mut tx,
                                    &sink_key,
                                    &listing.realm_id,
                                    "system",
                                    None,
                                    &listing.currency_id,
                                    CurrencyBucket::Free,
                                    None,
                                    true,
                                )
                                .await?;
                            self.engine
                                .apply_postings_in_tx(
                                    &mut tx,
                                    &listing.realm_id,
                                    &listing.currency_id,
                                    tx_id,
                                    &[
                                        CurrencyPosting {
                                            account_key: dep_key,
                                            delta: -listing.listing_deposit,
                                        },
                                        CurrencyPosting {
                                            account_key: sink_key,
                                            delta: listing.listing_deposit,
                                        },
                                    ],
                                    now,
                                )
                                .await?;
                            self.engine
                                .replace_auction_escrow_legs_in_tx(
                                    &mut tx,
                                    listing.listing_id,
                                    "deposit",
                                    &[],
                                )
                                .await?;
                            listing.deposit_escrow_legs.clear();
                        }

                        let unlock = self.engine.sql(
                            "UPDATE {{S}}.item_instances \
                             SET lock_kind = NULL, lock_ref = NULL, lock_expires_at = NULL, version = version + 1 \
                             WHERE instance_id = $1",
                        );
                        sqlx::query(&unlock)
                            .bind(listing.instance_id.as_uuid())
                            .execute(&mut *tx)
                            .await?;

                        let upd = self.engine.sql(
                            "UPDATE {{S}}.auction_listings \
                             SET status = 'expired', closed_at = $2, version = version + 1 \
                             WHERE listing_id = $1",
                        );
                        sqlx::query(&upd)
                            .bind(listing.listing_id.as_uuid())
                            .bind(now)
                            .execute(&mut *tx)
                            .await?;

                        self.engine
                            .delete_auction_projection_in_tx(&mut tx, listing.listing_id)
                            .await?;

                        listing.status = AuctionStatus::Expired;
                        listing.closed_at = Some(now);
                        let seller_subj = self
                            .engine
                            .ensure_subject_in_tx(
                                &mut tx,
                                &listing.realm_id,
                                &listing.seller_account_id,
                                now,
                            )
                            .await?;
                        self.engine
                            .append_event_in_tx(
                                &mut tx,
                                &listing.realm_id,
                                tx_id,
                                corr,
                                None,
                                None,
                                None,
                                None,
                                EventSource::ExpirySweeper,
                                EventType::AuctionExpired,
                                Some("no_bids"),
                                None,
                                Some(auction_event_snapshot(&listing, seller_subj, None)),
                                &[
                                    EntityRef::new(
                                        EntityType::Listing,
                                        listing.listing_id.to_string(),
                                    ),
                                    EntityRef::new(
                                        EntityType::Item,
                                        listing.instance_id.to_string(),
                                    ),
                                    EntityRef::new(EntityType::Account, seller_subj.to_string()),
                                ],
                                now,
                            )
                            .await?;
                    }

                    tx.commit().await?;
                    Ok(true)
                })
                .await?;

            if did_one {
                settled_total += 1;
            } else {
                break;
            }
        }
        Ok(settled_total)
    }

    /// Releases up to `batch_size` delayed seller auction payouts whose `payout_hold_until <= now`.
    pub async fn sweep_due_auction_payouts(&self, batch_size: i64) -> Result<usize> {
        let limit = usize::try_from(batch_size.max(1)).unwrap_or(1);
        let mut released_total = 0usize;

        for _ in 0..limit {
            let corr = self.engine.new_correlation_id();
            let did_one = self
                .engine
                .execute_with_retries(|_| async move {
                    let (mut tx, now) = self.engine.begin_tx().await?;
                    let sel = self.engine.sql(
                        "SELECT listing_id, realm_id, seller_account_id, seller_character_id, instance_id, \
                                template_id, valuation_bucket, quantity, metadata, currency_id, \
                                starting_bid, min_increment, buyout_price, listing_deposit, tax_bps, \
                                extend_on_late_bid_secs, highest_bidder_account_id, highest_bidder_character_id, \
                                highest_bidder_receive_container, highest_bid, status, payout_status, \
                                payout_hold_until, payout_amount, version, created_at, expires_at, closed_at \
                         FROM {{S}}.auction_listings \
                         WHERE status = 'sold' AND payout_status = 'held' \
                           AND payout_hold_until IS NOT NULL AND payout_hold_until <= $1 \
                         ORDER BY listing_id ASC \
                         FOR UPDATE SKIP LOCKED \
                         LIMIT 1",
                    );
                    let Some(row) = sqlx::query(&sel).bind(now).fetch_optional(&mut *tx).await?
                    else {
                        tx.commit().await?;
                        return Ok(false);
                    };

                    let listing = self.engine.hydrate_auction_in_tx(&mut tx, &row).await?;
                    let seller_subj = self
                        .engine
                        .ensure_subject_in_tx(
                            &mut tx,
                            &listing.realm_id,
                            &listing.seller_account_id,
                            now,
                        )
                        .await?;
                    let seller_owner_str = seller_subj.to_string();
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
                        let sk = player_currency_account_key(
                            &listing.realm_id,
                            &seller_owner_str,
                            listing.seller_character_id.as_ref(),
                            &listing.currency_id,
                            leg.bucket,
                            leg.expires_at,
                        );
                        self.engine
                            .ensure_currency_account_in_tx(
                                &mut tx,
                                &sk,
                                &listing.realm_id,
                                &seller_owner_str,
                                listing.seller_character_id.as_ref(),
                                &listing.currency_id,
                                leg.bucket,
                                leg.expires_at,
                                false,
                            )
                            .await?;
                        postings.push(CurrencyPosting {
                            account_key: sk,
                            delta: leg.amount,
                        });
                    }

                    let tx_id = TxId::new_v7(now);
                    self.engine
                        .apply_postings_in_tx(
                            &mut tx,
                            &listing.realm_id,
                            &listing.currency_id,
                            tx_id,
                            &postings,
                            now,
                        )
                        .await?;
                    self.engine
                        .replace_auction_escrow_legs_in_tx(&mut tx, listing.listing_id, "payout", &[])
                        .await?;

                    let upd = self.engine.sql(
                        "UPDATE {{S}}.auction_listings \
                         SET payout_status = 'settled', version = version + 1 \
                         WHERE listing_id = $1",
                    );
                    sqlx::query(&upd)
                        .bind(listing.listing_id.as_uuid())
                        .execute(&mut *tx)
                        .await?;

                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            &listing.realm_id,
                            tx_id,
                            corr,
                            None,
                            None,
                            Some(&seller_owner_str),
                            listing.seller_character_id.as_ref(),
                            EventSource::ExpirySweeper,
                            EventType::AuctionPayoutSettled,
                            None,
                            None,
                            Some(json!({
                                "listing_id": listing.listing_id,
                                "seller_subject_id": seller_subj,
                                "payout_amount": listing.payout_amount,
                            })),
                            &[
                                EntityRef::new(EntityType::Listing, listing.listing_id.to_string()),
                                EntityRef::new(EntityType::Account, seller_owner_str.clone()),
                            ],
                            now,
                        )
                        .await?;

                    tx.commit().await?;
                    Ok(true)
                })
                .await?;

            if did_one {
                released_total += 1;
            } else {
                break;
            }
        }
        Ok(released_total)
    }
}
