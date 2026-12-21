//! Pure in-memory reference economy engine for deterministic simulation, chaos fuzzing,
//! and differential verification against PostgreSQL.

use crate::auction::{AuctionListing, DEFAULT_MAX_ACTIVE_LISTINGS_PER_ACCOUNT};
use crate::clock::Clock;
use crate::error::{EconomyError, Result};
use crate::events::{
    CursorPage, EconomyEvent, EntityRef, EntityType, EventSource, EventType, OUTBOX_SCHEMA_VERSION,
    OutboxEvent, RejectedAttempt, TimelineEntry, item_event_snapshot, trade_event_snapshot,
};
use crate::ids::{
    AccountId, CharacterId, ContainerId, CorrelationId, CurrencyId, EventId, IdempotencyKey,
    InstanceId, ListingId, LockRef, PreparedTokenId, ProviderTxId, RealmId, SubjectId, TemplateId,
    TradeId, TxId,
};
use crate::invariants::{InvariantReport, LedgerEntryRecord, LedgerSnapshot, verify_invariants};
use crate::liveops::IapGrantRecord;
use crate::prepare::{
    PreparedTradeCommitToken, PreparedTransferToken, canonical_request_hash, canonicalize_json,
};
use crate::trade::{
    DEFAULT_MAX_OPEN_TRADES_PER_CHARACTER, TradeMutation, TradeSession, TradeStatus,
    add_escrow_legs, take_refund_legs,
};
use crate::types::{
    AdminContext, BindingPolicy, CircuitBreakers, CurrencyAccount, CurrencyBucket, CurrencyPosting,
    ItemInstance, ItemLock, LockKind, MetadataPatch, SpendPriority, SubjectIdentity, TemplateRule,
    apply_metadata_patch, checked_add_i64, escrow_trade_account_key, plan_spend_split,
    player_currency_account_key, system_sink_stripe, validate_balanced_postings,
    validate_new_or_growing_stack, validate_split_or_consume, validate_transfer_binding,
};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;

#[derive(Debug, Clone)]
struct IdempotencyRecord {
    request_hash: String,
    response_json: Value,
    expires_at: DateTime<Utc>,
}

/// Configuration for [`MemoryEngine`].
#[derive(Debug, Clone)]
pub struct MemoryConfig {
    /// Maximum simultaneous open P2P trades per character/account.
    pub max_open_trades_per_character: i64,
    /// Maximum simultaneous active auction listings per account per realm.
    pub max_active_listings_per_account: i64,
    /// TTL for cached idempotency responses.
    pub idempotency_ttl: Duration,
    /// Default TTL for prepared FFI optimistic tokens.
    pub prepared_token_ttl: Duration,
    /// Default destination container for items received via P2P trade.
    pub default_trade_receive_container: ContainerId,
    /// When `true`, generate deterministic UUIDv7 values from clock + monotonic sequence.
    pub deterministic_ids: bool,
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self {
            max_open_trades_per_character: DEFAULT_MAX_OPEN_TRADES_PER_CHARACTER,
            max_active_listings_per_account: DEFAULT_MAX_ACTIVE_LISTINGS_PER_ACCOUNT,
            idempotency_ttl: Duration::hours(24),
            prepared_token_ttl: Duration::seconds(30),
            default_trade_receive_container: ContainerId::new("backpack")
                .unwrap_or_else(|_| unreachable!("static non-empty container")),
            deterministic_ids: true,
        }
    }
}

/// Result of splitting a stack or patching metadata on a subset of a stack.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitResult {
    /// Updated parent stack with reduced quantity.
    pub parent: ItemInstance,
    /// Newly created child stack carrying the split quantity.
    pub child: ItemInstance,
    /// Explicit parent reference for studio sidecar-table handlers.
    pub parent_instance_id: InstanceId,
}

/// Result of a currency transfer across one or more buckets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CurrencyTransferResult {
    /// Atomic transaction ID.
    pub tx_id: TxId,
    /// Balanced double-entry legs committed.
    pub postings: Vec<CurrencyPosting>,
}

/// Complete Sans-I/O reference engine implementing `PlayerOps`, `AdminOps`, `SweeperOps`, and `DebugOps`.
pub struct MemoryEngine {
    clock: Arc<dyn Clock>,
    config: MemoryConfig,
    seq: u64,
    items: BTreeMap<InstanceId, ItemInstance>,
    currency_accounts: BTreeMap<String, CurrencyAccount>,
    ledger_entries: Vec<LedgerEntryRecord>,
    trades: BTreeMap<TradeId, TradeSession>,
    auctions: BTreeMap<ListingId, AuctionListing>,
    iap_grants: BTreeMap<(RealmId, ProviderTxId), IapGrantRecord>,
    template_rules: BTreeMap<(RealmId, TemplateId), TemplateRule>,
    breakers: BTreeMap<RealmId, CircuitBreakers>,
    subjects: BTreeMap<(RealmId, AccountId), SubjectId>,
    subject_identities: BTreeMap<SubjectId, SubjectIdentity>,
    idempotency: BTreeMap<(RealmId, IdempotencyKey), IdempotencyRecord>,
    events: Vec<EconomyEvent>,
    rejected_attempts: Vec<RejectedAttempt>,
    outbox: Vec<OutboxEvent>,
}

impl MemoryEngine {
    /// Creates an empty reference engine driven by `clock`.
    pub fn new(clock: Arc<dyn Clock>, config: MemoryConfig) -> Self {
        Self {
            clock,
            config,
            seq: 1,
            items: BTreeMap::new(),
            currency_accounts: BTreeMap::new(),
            ledger_entries: Vec::new(),
            trades: BTreeMap::new(),
            auctions: BTreeMap::new(),
            iap_grants: BTreeMap::new(),
            template_rules: BTreeMap::new(),
            breakers: BTreeMap::new(),
            subjects: BTreeMap::new(),
            subject_identities: BTreeMap::new(),
            idempotency: BTreeMap::new(),
            events: Vec::new(),
            rejected_attempts: Vec::new(),
            outbox: Vec::new(),
        }
    }

    /// Returns the player-facing API handle.
    pub fn player(&mut self) -> MemoryPlayerOps<'_> {
        MemoryPlayerOps { engine: self }
    }

    /// Returns the audited admin-facing API handle.
    pub fn admin(&mut self) -> MemoryAdminOps<'_> {
        MemoryAdminOps { engine: self }
    }

    /// Returns the background sweeper/maintenance API handle.
    pub fn sweeper(&mut self) -> MemorySweeperOps<'_> {
        MemorySweeperOps { engine: self }
    }

    /// Returns the read-only forensic debug query handle.
    pub fn debug(&self) -> MemoryDebugOps<'_> {
        MemoryDebugOps { engine: self }
    }

    /// Returns a snapshot of all core state for invariant verification.
    pub fn snapshot(&self) -> LedgerSnapshot {
        LedgerSnapshot {
            items: self.items.values().cloned().collect(),
            currency_accounts: self.currency_accounts.values().cloned().collect(),
            ledger_entries: self.ledger_entries.clone(),
            trades: self.trades.values().cloned().collect(),
            auctions: self.auctions.values().cloned().collect(),
        }
    }

    /// Runs the global conservation-of-mass and lock/escrow auditor.
    pub fn verify_invariants(&self) -> InvariantReport {
        verify_invariants(&self.snapshot())
    }

    /// Returns all committed transactional outbox events.
    pub fn outbox_events(&self) -> &[OutboxEvent] {
        &self.outbox
    }

    /// Returns all committed forensic lifecycle events.
    pub fn events(&self) -> &[EconomyEvent] {
        &self.events
    }

    /// Returns all active item instances.
    pub fn items(&self) -> &BTreeMap<InstanceId, ItemInstance> {
        &self.items
    }

    /// Returns all currency accounts.
    pub fn currency_accounts(&self) -> &BTreeMap<String, CurrencyAccount> {
        &self.currency_accounts
    }

    /// Returns all trade sessions.
    pub fn trades(&self) -> &BTreeMap<TradeId, TradeSession> {
        &self.trades
    }

    /// Returns all auction listings.
    pub fn auctions(&self) -> &BTreeMap<ListingId, AuctionListing> {
        &self.auctions
    }

    /// Computes a deterministic SHA-256 fingerprint of all economy state & committed events.
    pub fn state_fingerprint(&self) -> Result<String> {
        let state = json!({
            "items": self.items.values().collect::<Vec<_>>(),
            "currency_accounts": self.currency_accounts.values().collect::<Vec<_>>(),
            "ledger_entries": &self.ledger_entries,
            "trades": self.trades.values().collect::<Vec<_>>(),
            "auctions": self.auctions.values().collect::<Vec<_>>(),
            "events_len": self.events.len(),
            "rejected_len": self.rejected_attempts.len(),
            "outbox_len": self.outbox.len(),
        });
        let canonical = canonicalize_json(&state);
        let bytes = serde_json::to_vec(&canonical).map_err(|e| EconomyError::Internal {
            message: format!("fingerprint encode failed: {e}"),
        })?;
        let mut hasher = Sha256::new();
        hasher.update(bytes);
        Ok(hex::encode(hasher.finalize()))
    }

    /// Computes total spendable balance for an account/currency at authoritative `now`.
    pub fn spendable_balance(
        &self,
        realm_id: &RealmId,
        account_id: &AccountId,
        character_id: Option<&CharacterId>,
        currency_id: &CurrencyId,
    ) -> i64 {
        let now = self.clock.now();
        let Some(&sid) = self.subjects.get(&(realm_id.clone(), account_id.clone())) else {
            return 0;
        };
        let owner_str = sid.to_string();
        self.currency_accounts
            .values()
            .filter(|a| {
                &a.realm_id == realm_id
                    && a.account_id.as_str() == owner_str
                    && a.character_id.as_ref() == character_id
                    && &a.currency_id == currency_id
                    && a.is_spendable_at(now)
            })
            .map(|a| a.balance)
            .sum()
    }

    fn next_seq(&mut self) -> u64 {
        let s = self.seq;
        self.seq += 1;
        s
    }

    fn new_instance_id(&mut self, now: DateTime<Utc>) -> InstanceId {
        if self.config.deterministic_ids {
            InstanceId::deterministic(now, self.next_seq())
        } else {
            InstanceId::new_v7(now)
        }
    }

    fn new_trade_id(&mut self, now: DateTime<Utc>) -> TradeId {
        if self.config.deterministic_ids {
            TradeId::deterministic(now, self.next_seq())
        } else {
            TradeId::new_v7(now)
        }
    }

    fn new_listing_id(&mut self, now: DateTime<Utc>) -> ListingId {
        if self.config.deterministic_ids {
            ListingId::deterministic(now, self.next_seq())
        } else {
            ListingId::new_v7(now)
        }
    }

    fn new_event_id(&mut self, now: DateTime<Utc>) -> EventId {
        if self.config.deterministic_ids {
            EventId::deterministic(now, self.next_seq())
        } else {
            EventId::new_v7(now)
        }
    }

    fn new_tx_id(&mut self, now: DateTime<Utc>) -> TxId {
        if self.config.deterministic_ids {
            TxId::deterministic(now, self.next_seq())
        } else {
            TxId::new_v7(now)
        }
    }

    fn new_correlation_id(&mut self, now: DateTime<Utc>) -> CorrelationId {
        if self.config.deterministic_ids {
            CorrelationId::deterministic(now, self.next_seq())
        } else {
            CorrelationId::new_v7(now)
        }
    }

    fn new_subject_id(&mut self, now: DateTime<Utc>) -> SubjectId {
        if self.config.deterministic_ids {
            SubjectId::deterministic(now, self.next_seq())
        } else {
            SubjectId::new_v7(now)
        }
    }

    fn new_prepared_token_id(&mut self, now: DateTime<Utc>) -> PreparedTokenId {
        if self.config.deterministic_ids {
            PreparedTokenId::deterministic(now, self.next_seq())
        } else {
            PreparedTokenId::new_v7(now)
        }
    }

    fn ensure_subject(
        &mut self,
        realm_id: &RealmId,
        account_id: &AccountId,
        now: DateTime<Utc>,
    ) -> SubjectId {
        let key = (realm_id.clone(), account_id.clone());
        if let Some(&sid) = self.subjects.get(&key) {
            return sid;
        }
        let sid = self.new_subject_id(now);
        self.subjects.insert(key, sid);
        self.subject_identities.insert(
            sid,
            SubjectIdentity {
                subject_id: sid,
                realm_id: realm_id.clone(),
                external_account_id: Some(account_id.clone()),
                anonymized_at: None,
            },
        );
        sid
    }

    fn realm_breakers(&self, realm_id: &RealmId) -> CircuitBreakers {
        self.breakers.get(realm_id).cloned().unwrap_or_default()
    }

    fn check_idempotency<T: for<'de> Deserialize<'de>>(
        &self,
        realm_id: &RealmId,
        key: &IdempotencyKey,
        request_hash: &str,
    ) -> Result<Option<T>> {
        if let Some(rec) = self.idempotency.get(&(realm_id.clone(), key.clone())) {
            if rec.request_hash != request_hash {
                return Err(EconomyError::IdempotencyConflict {
                    key: key.to_string(),
                });
            }
            let parsed = serde_json::from_value(rec.response_json.clone()).map_err(|e| {
                EconomyError::Internal {
                    message: format!("failed to decode cached idempotency response: {e}"),
                }
            })?;
            return Ok(Some(parsed));
        }
        Ok(None)
    }

    fn store_idempotency<T: Serialize>(
        &mut self,
        realm_id: &RealmId,
        key: &IdempotencyKey,
        request_hash: String,
        response: &T,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let response_json = serde_json::to_value(response).map_err(|e| EconomyError::Internal {
            message: format!("failed to encode idempotency response: {e}"),
        })?;
        self.idempotency.insert(
            (realm_id.clone(), key.clone()),
            IdempotencyRecord {
                request_hash,
                response_json,
                expires_at: now + self.config.idempotency_ttl,
            },
        );
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn record_rejection(
        &mut self,
        realm_id: &RealmId,
        correlation_id: CorrelationId,
        idempotency_key: Option<&IdempotencyKey>,
        actor_account_id: Option<&AccountId>,
        entity_type: Option<EntityType>,
        entity_id: Option<String>,
        action: &str,
        err: &EconomyError,
        now: DateTime<Utc>,
    ) {
        let attempt_id = self.new_event_id(now);
        let details =
            serde_json::to_value(err).unwrap_or_else(|_| json!({ "error": err.to_string() }));
        let actor_subj = actor_account_id.map(|acc| {
            let sid = self.ensure_subject(realm_id, acc, now);
            AccountId::new(sid.to_string()).unwrap_or_else(|_| acc.clone())
        });
        let entity_id = if entity_type == Some(EntityType::Account) {
            actor_subj.as_ref().map(AccountId::to_string).or(entity_id)
        } else {
            entity_id
        };
        self.rejected_attempts.push(RejectedAttempt {
            attempt_id,
            occurred_at: now,
            realm_id: realm_id.clone(),
            correlation_id,
            idempotency_key: idempotency_key.cloned(),
            actor_account_id: actor_subj,
            entity_type,
            entity_id,
            action: action.to_string(),
            error_code: err.code().to_string(),
            details,
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn record_event(
        &mut self,
        realm_id: &RealmId,
        tx_id: TxId,
        correlation_id: CorrelationId,
        causation_id: Option<EventId>,
        idempotency_key: Option<&IdempotencyKey>,
        actor_ref: Option<String>,
        actor_character_id: Option<CharacterId>,
        source: EventSource,
        event_type: EventType,
        reason_code: Option<String>,
        state_before: Option<Value>,
        state_after: Option<Value>,
        entity_refs: Vec<EntityRef>,
        now: DateTime<Utc>,
    ) -> EventId {
        let event_id = self.new_event_id(now);
        let primary = entity_refs.first().cloned().unwrap_or_else(|| {
            EntityRef::new(
                EntityType::Account,
                actor_ref.clone().unwrap_or_else(|| "system".to_string()),
            )
        });
        let outbox_id = self.new_event_id(now);
        let payload = json!({
            "event_id": event_id,
            "tx_id": tx_id,
            "causation_id": causation_id,
            "event_type": event_type.as_str(),
            "state_before": &state_before,
            "state_after": &state_after,
            "reason_code": &reason_code,
        });
        self.outbox.push(OutboxEvent {
            outbox_id,
            schema_version: OUTBOX_SCHEMA_VERSION,
            occurred_at: now,
            realm_id: realm_id.clone(),
            event_type,
            aggregate_type: primary.entity_type,
            aggregate_id: primary.entity_id,
            payload,
        });
        self.events.push(EconomyEvent {
            event_id,
            occurred_at: now,
            realm_id: realm_id.clone(),
            tx_id,
            correlation_id,
            causation_id,
            idempotency_key: idempotency_key.cloned(),
            actor_account_id: actor_ref,
            actor_character_id,
            source,
            server_node_id: Some("memory".to_string()),
            event_type,
            reason_code,
            state_before,
            state_after,
            entity_refs,
        });
        event_id
    }

    #[allow(clippy::too_many_arguments)]
    fn record_trade_revision_events(
        &mut self,
        realm_id: &RealmId,
        trade_id: TradeId,
        actor_subj: SubjectId,
        tx_id: TxId,
        corr: CorrelationId,
        parent_event_id: EventId,
        idem: Option<&IdempotencyKey>,
        mutation: TradeMutation,
        now: DateTime<Utc>,
    ) {
        let refs = vec![
            EntityRef::new(EntityType::Trade, trade_id.to_string()),
            EntityRef::new(EntityType::Account, actor_subj.to_string()),
        ];
        self.record_event(
            realm_id,
            tx_id,
            corr,
            Some(parent_event_id),
            idem,
            Some(actor_subj.to_string()),
            None,
            EventSource::PlayerRpc,
            EventType::TradeRevisionBumped,
            None,
            Some(json!({ "revision": mutation.old_revision })),
            Some(json!({ "revision": mutation.new_revision })),
            refs.clone(),
            now,
        );
        if mutation.confirmations_reset {
            self.record_event(
                realm_id,
                tx_id,
                corr,
                Some(parent_event_id),
                idem,
                Some(actor_subj.to_string()),
                None,
                EventSource::PlayerRpc,
                EventType::TradeUnconfirmed,
                Some("revision_bumped".to_string()),
                Some(json!({ "confirmed": true })),
                Some(json!({ "confirmed": false, "revision": mutation.new_revision })),
                refs,
                now,
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_lazy_unlock_if_expired(
        &mut self,
        item: &ItemInstance,
        owner_subj: SubjectId,
        tx_id: TxId,
        corr: CorrelationId,
        now: DateTime<Utc>,
    ) {
        if let Some(lock) = &item.lock
            && !lock.is_active_at(now)
        {
            self.record_event(
                &item.realm_id,
                tx_id,
                corr,
                None,
                None,
                Some(owner_subj.to_string()),
                None,
                EventSource::ExpirySweeper,
                EventType::ItemUnlocked,
                Some("lock_expired".to_string()),
                Some(json!({ "lock": lock })),
                Some(json!({ "lock": null })),
                vec![
                    EntityRef::new(EntityType::Item, item.instance_id.to_string()),
                    EntityRef::new(EntityType::Account, owner_subj.to_string()),
                ],
                now,
            );
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn ensure_currency_account(
        &mut self,
        account_key: String,
        realm_id: &RealmId,
        owner_id: &AccountId,
        character_id: Option<CharacterId>,
        currency_id: &CurrencyId,
        bucket: CurrencyBucket,
        expires_at: Option<DateTime<Utc>>,
        allow_negative: bool,
    ) {
        self.currency_accounts
            .entry(account_key.clone())
            .or_insert_with(|| CurrencyAccount {
                account_key,
                realm_id: realm_id.clone(),
                account_id: owner_id.clone(),
                character_id,
                currency_id: currency_id.clone(),
                bucket,
                expires_at,
                balance: 0,
                allow_negative,
                version: 1,
            });
    }

    fn apply_postings(
        &mut self,
        realm_id: &RealmId,
        currency_id: &CurrencyId,
        postings: &[CurrencyPosting],
    ) -> Result<()> {
        validate_balanced_postings(postings)?;
        let mut net_per_account: BTreeMap<&str, i64> = BTreeMap::new();
        for leg in postings {
            let entry = net_per_account.entry(leg.account_key.as_str()).or_insert(0);
            *entry = checked_add_i64(*entry, leg.delta, "aggregate_posting")?;
        }
        for (&key, &delta) in &net_per_account {
            let acc = self
                .currency_accounts
                .get(key)
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "currency_account".to_string(),
                    entity_id: key.to_string(),
                })?;
            let next = checked_add_i64(acc.balance, delta, "apply_posting")?;
            if !acc.allow_negative && next < 0 {
                return Err(EconomyError::InsufficientFunds {
                    account_id: acc.account_id.to_string(),
                    currency_id: acc.currency_id.to_string(),
                    required: delta.saturating_neg(),
                    available: acc.balance,
                });
            }
        }
        for (&key, &delta) in &net_per_account {
            if let Some(acc) = self.currency_accounts.get_mut(key) {
                acc.balance = checked_add_i64(acc.balance, delta, "apply_posting")?;
                acc.version += 1;
            }
        }
        for leg in postings {
            self.ledger_entries.push(LedgerEntryRecord {
                realm_id: realm_id.clone(),
                currency_id: currency_id.clone(),
                account_key: leg.account_key.clone(),
                delta: leg.delta,
            });
        }
        Ok(())
    }

    fn count_open_trades_for(
        &self,
        realm_id: &RealmId,
        account_id: &AccountId,
        character_id: Option<&CharacterId>,
        now: DateTime<Utc>,
    ) -> i64 {
        let mut count = 0i64;
        for trade in self.trades.values() {
            if &trade.realm_id == realm_id
                && trade.status == TradeStatus::Open
                && trade.expires_at > now
            {
                let matches_init = &trade.initiator.account_id == account_id
                    && trade.initiator.character_id.as_ref() == character_id;
                let matches_other = &trade.counterparty.account_id == account_id
                    && trade.counterparty.character_id.as_ref() == character_id;
                if matches_init || matches_other {
                    count += 1;
                }
            }
        }
        count
    }

    #[allow(clippy::too_many_arguments)]
    fn release_trade_escrow_and_locks(
        &mut self,
        trade: &TradeSession,
        target_status: TradeStatus,
        event_type: EventType,
        source: EventSource,
        actor_subj: Option<SubjectId>,
        tx_id: TxId,
        correlation_id: CorrelationId,
        idem: Option<&IdempotencyKey>,
        now: DateTime<Utc>,
    ) -> Result<()> {
        for &iid in trade
            .initiator
            .item_offers
            .iter()
            .chain(trade.counterparty.item_offers.iter())
        {
            if let Some(item) = self.items.get_mut(&iid) {
                item.lock = None;
                item.version += 1;
            }
        }

        // Refund EVERY escrowed leg back to its EXACT originating currency bucket (zero laundering).
        for side in [&trade.initiator, &trade.counterparty] {
            for (cur, legs) in &side.escrow_legs {
                let total: i64 = legs.iter().map(|l| l.amount).sum();
                if total <= 0 {
                    continue;
                }
                let escrow_key = escrow_trade_account_key(&trade.realm_id, trade.trade_id, cur);
                let mut postings = Vec::with_capacity(legs.len() + 1);
                postings.push(CurrencyPosting {
                    account_key: escrow_key,
                    delta: -total,
                });
                for leg in legs {
                    postings.push(CurrencyPosting {
                        account_key: leg.source_account_key.clone(),
                        delta: leg.amount,
                    });
                }
                self.apply_postings(&trade.realm_id, cur, &postings)?;
            }
        }

        if let Some(stored) = self.trades.get_mut(&trade.trade_id) {
            stored.status = target_status;
            stored.initiator.escrow_legs.clear();
            stored.counterparty.escrow_legs.clear();
        }
        let init_subj = self.ensure_subject(&trade.realm_id, &trade.initiator.account_id, now);
        let other_subj = self.ensure_subject(&trade.realm_id, &trade.counterparty.account_id, now);
        self.record_event(
            &trade.realm_id,
            tx_id,
            correlation_id,
            None,
            idem,
            actor_subj.map(|s| s.to_string()),
            None,
            source,
            event_type,
            None,
            Some(json!({ "status": "open", "revision": trade.revision })),
            Some(json!({ "status": target_status.as_str(), "revision": trade.revision })),
            vec![
                EntityRef::new(EntityType::Trade, trade.trade_id.to_string()),
                EntityRef::new(EntityType::Account, init_subj.to_string()),
                EntityRef::new(EntityType::Account, other_subj.to_string()),
            ],
            now,
        );
        Ok(())
    }
}

/// Player-facing operations enforcing ownership, locks, binding, caps, and circuit breakers.
pub struct MemoryPlayerOps<'a> {
    engine: &'a mut MemoryEngine,
}

impl MemoryPlayerOps<'_> {
    /// Transfers an unlocked, non-bound item stack to a new owner/container.
    #[allow(clippy::too_many_arguments)]
    pub fn transfer_item(
        &mut self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        instance_id: InstanceId,
        to_account: &AccountId,
        to_character: Option<CharacterId>,
        to_container: ContainerId,
        expected_version: Option<i64>,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ItemInstance> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "transfer_item",
            &json!({
                "realm_id": realm_id, "actor": actor_account, "instance_id": instance_id,
                "to_account": to_account, "to_character": to_character, "to_container": to_container,
                "expected_version": expected_version
            }),
        )?;
        if let Some(cached) =
            self.engine
                .check_idempotency::<ItemInstance>(realm_id, idempotency_key, &req_hash)?
        {
            return Ok(cached);
        }

        let res = (|| -> Result<ItemInstance> {
            let breakers = self.engine.realm_breakers(realm_id);
            breakers.ensure_account_not_quarantined(actor_account)?;
            let item = self
                .engine
                .items
                .get(&instance_id)
                .filter(|i| &i.realm_id == realm_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "item".to_string(),
                    entity_id: instance_id.to_string(),
                })?;
            if &item.account_id != actor_account {
                return Err(EconomyError::UnauthorizedOwner {
                    entity_id: instance_id.to_string(),
                    expected_account: item.account_id.to_string(),
                    actual_account: actor_account.to_string(),
                });
            }
            if let Some(exp) = expected_version
                && item.version != exp
            {
                return Err(EconomyError::StaleVersion {
                    entity_id: instance_id.to_string(),
                    expected: exp,
                    actual: item.version,
                });
            }
            item.ensure_unlocked(now)?;
            breakers.ensure_template_not_frozen(&item.template_id)?;
            let rule = self
                .engine
                .template_rules
                .get(&(realm_id.clone(), item.template_id.clone()));
            validate_transfer_binding(&item, to_account, to_character.as_ref(), rule)?;

            let from_subj = self.engine.ensure_subject(realm_id, actor_account, now);
            let to_subj = self.engine.ensure_subject(realm_id, to_account, now);
            let tx_id = self.engine.new_tx_id(now);
            self.engine
                .emit_lazy_unlock_if_expired(&item, from_subj, tx_id, corr, now);

            let before = Some(item_event_snapshot(&item, from_subj));
            let mut updated = item;
            updated.account_id = to_account.clone();
            updated.character_id = to_character;
            updated.container_id = to_container;
            updated.lock = None;
            updated.version += 1;
            let after = Some(item_event_snapshot(&updated, to_subj));

            self.engine.items.insert(instance_id, updated.clone());
            self.engine.record_event(
                realm_id,
                tx_id,
                corr,
                None,
                Some(idempotency_key),
                Some(from_subj.to_string()),
                None,
                EventSource::PlayerRpc,
                EventType::ItemMovedContainer,
                None,
                before,
                after,
                vec![
                    EntityRef::new(EntityType::Item, instance_id.to_string()),
                    EntityRef::new(EntityType::Account, from_subj.to_string()),
                    EntityRef::new(EntityType::Account, to_subj.to_string()),
                ],
                now,
            );
            Ok(updated)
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
                    Some(actor_account),
                    Some(EntityType::Item),
                    Some(instance_id.to_string()),
                    "transfer_item",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }

    /// Prepares an optimistic transfer token without holding locks across FFI boundaries.
    #[allow(clippy::too_many_arguments)]
    pub fn prepare_transfer_item(
        &mut self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        instance_id: InstanceId,
        to_account: &AccountId,
        to_character: Option<CharacterId>,
        to_container: ContainerId,
    ) -> Result<PreparedTransferToken> {
        let now = self.engine.clock.now();
        let breakers = self.engine.realm_breakers(realm_id);
        breakers.ensure_account_not_quarantined(actor_account)?;
        let item = self
            .engine
            .items
            .get(&instance_id)
            .filter(|i| &i.realm_id == realm_id)
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "item".to_string(),
                entity_id: instance_id.to_string(),
            })?;
        if &item.account_id != actor_account {
            return Err(EconomyError::UnauthorizedOwner {
                entity_id: instance_id.to_string(),
                expected_account: item.account_id.to_string(),
                actual_account: actor_account.to_string(),
            });
        }
        item.ensure_unlocked(now)?;
        breakers.ensure_template_not_frozen(&item.template_id)?;
        let rule = self
            .engine
            .template_rules
            .get(&(realm_id.clone(), item.template_id.clone()));
        validate_transfer_binding(item, to_account, to_character.as_ref(), rule)?;

        let version = item.version;
        let token_id = self.engine.new_prepared_token_id(now);
        Ok(PreparedTransferToken {
            token_id,
            realm_id: realm_id.clone(),
            instance_id,
            expected_version: version,
            expected_from_account: actor_account.clone(),
            to_account: to_account.clone(),
            to_character,
            to_container,
            issued_at: now,
            expires_at: now + self.engine.config.prepared_token_ttl,
        })
    }

    /// Commits a previously prepared transfer token, re-verifying all TOCTOU preconditions.
    pub fn commit_prepared_transfer(
        &mut self,
        token: &PreparedTransferToken,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ItemInstance> {
        let now = self.engine.clock.now();
        token.ensure_valid_at(now)?;
        self.transfer_item(
            &token.realm_id,
            &token.expected_from_account,
            token.instance_id,
            &token.to_account,
            token.to_character.clone(),
            token.to_container.clone(),
            Some(token.expected_version),
            idempotency_key,
        )
    }

    /// Splits a quantity off an unlocked stack (grandfathered oversized/retired stacks remain splittable).
    pub fn split_item(
        &mut self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        instance_id: InstanceId,
        split_qty: i64,
        idempotency_key: &IdempotencyKey,
    ) -> Result<SplitResult> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "split_item",
            &json!({ "realm_id": realm_id, "actor": actor_account, "instance_id": instance_id, "split_qty": split_qty }),
        )?;
        if let Some(cached) =
            self.engine
                .check_idempotency::<SplitResult>(realm_id, idempotency_key, &req_hash)?
        {
            return Ok(cached);
        }

        let res = (|| -> Result<SplitResult> {
            let breakers = self.engine.realm_breakers(realm_id);
            breakers.ensure_account_not_quarantined(actor_account)?;
            let item = self
                .engine
                .items
                .get(&instance_id)
                .filter(|i| &i.realm_id == realm_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "item".to_string(),
                    entity_id: instance_id.to_string(),
                })?;
            if &item.account_id != actor_account {
                return Err(EconomyError::UnauthorizedOwner {
                    entity_id: instance_id.to_string(),
                    expected_account: item.account_id.to_string(),
                    actual_account: actor_account.to_string(),
                });
            }
            breakers.ensure_template_not_frozen(&item.template_id)?;
            item.ensure_unlocked(now)?;
            let remaining =
                validate_split_or_consume(instance_id, item.quantity, split_qty, false)?;

            let subj = self.engine.ensure_subject(realm_id, actor_account, now);
            let tx_id = self.engine.new_tx_id(now);
            self.engine
                .emit_lazy_unlock_if_expired(&item, subj, tx_id, corr, now);

            let before = Some(item_event_snapshot(&item, subj));
            let child_id = self.engine.new_instance_id(now);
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

            self.engine.items.insert(instance_id, parent.clone());
            self.engine.items.insert(child_id, child.clone());
            self.engine.record_event(
                realm_id,
                tx_id,
                corr,
                None,
                Some(idempotency_key),
                Some(subj.to_string()),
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
                vec![
                    EntityRef::new(EntityType::Item, instance_id.to_string()),
                    EntityRef::new(EntityType::Item, child_id.to_string()),
                    EntityRef::new(EntityType::Account, subj.to_string()),
                ],
                now,
            );
            Ok(SplitResult {
                parent,
                child,
                parent_instance_id: instance_id,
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
                    Some(actor_account),
                    Some(EntityType::Item),
                    Some(instance_id.to_string()),
                    "split_item",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }

    /// Merges `source_id` completely into `target_id` when compatible and within stack caps.
    pub fn merge_items(
        &mut self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        source_id: InstanceId,
        target_id: InstanceId,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ItemInstance> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "merge_items",
            &json!({ "realm_id": realm_id, "actor": actor_account, "source_id": source_id, "target_id": target_id }),
        )?;
        if let Some(cached) =
            self.engine
                .check_idempotency::<ItemInstance>(realm_id, idempotency_key, &req_hash)?
        {
            return Ok(cached);
        }

        let res = (|| -> Result<ItemInstance> {
            if source_id == target_id {
                return Err(EconomyError::InvalidInput {
                    field: "target_id".to_string(),
                    reason: "cannot merge a stack into itself".to_string(),
                });
            }
            let breakers = self.engine.realm_breakers(realm_id);
            breakers.ensure_account_not_quarantined(actor_account)?;
            let src = self
                .engine
                .items
                .get(&source_id)
                .filter(|i| &i.realm_id == realm_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "item".to_string(),
                    entity_id: source_id.to_string(),
                })?;
            let dst = self
                .engine
                .items
                .get(&target_id)
                .filter(|i| &i.realm_id == realm_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "item".to_string(),
                    entity_id: target_id.to_string(),
                })?;
            if &src.account_id != actor_account || &dst.account_id != actor_account {
                return Err(EconomyError::UnauthorizedOwner {
                    entity_id: source_id.to_string(),
                    expected_account: src.account_id.to_string(),
                    actual_account: actor_account.to_string(),
                });
            }
            breakers.ensure_template_not_frozen(&src.template_id)?;
            src.ensure_unlocked(now)?;
            dst.ensure_unlocked(now)?;
            if src.template_id != dst.template_id
                || src.character_id != dst.character_id
                || src.container_id != dst.container_id
                || src.binding_policy != dst.binding_policy
                || canonicalize_json(&src.metadata) != canonicalize_json(&dst.metadata)
            {
                return Err(EconomyError::StackMergeMismatch {
                    reason: "template, character, container, binding, and metadata must match"
                        .to_string(),
                });
            }

            let combined = checked_add_i64(dst.quantity, src.quantity, "merge_items")?;
            let rule = self
                .engine
                .template_rules
                .get(&(realm_id.clone(), dst.template_id.clone()));
            validate_new_or_growing_stack(rule, combined, false)?;

            let subj = self.engine.ensure_subject(realm_id, actor_account, now);
            let tx_id = self.engine.new_tx_id(now);
            self.engine
                .emit_lazy_unlock_if_expired(&src, subj, tx_id, corr, now);
            self.engine
                .emit_lazy_unlock_if_expired(&dst, subj, tx_id, corr, now);

            let before = json!({
                "source": item_event_snapshot(&src, subj),
                "target": item_event_snapshot(&dst, subj)
            });
            let mut merged = dst;
            merged.quantity = combined;
            merged.lock = None;
            merged.version += 1;

            self.engine.items.remove(&source_id);
            self.engine.items.insert(target_id, merged.clone());
            self.engine.record_event(
                realm_id,
                tx_id,
                corr,
                None,
                Some(idempotency_key),
                Some(subj.to_string()),
                None,
                EventSource::PlayerRpc,
                EventType::ItemMerged,
                None,
                Some(before),
                Some(item_event_snapshot(&merged, subj)),
                vec![
                    EntityRef::new(EntityType::Item, source_id.to_string()),
                    EntityRef::new(EntityType::Item, target_id.to_string()),
                    EntityRef::new(EntityType::Account, subj.to_string()),
                ],
                now,
            );
            Ok(merged)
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
                    Some(actor_account),
                    Some(EntityType::Item),
                    Some(target_id.to_string()),
                    "merge_items",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }

    /// Updates JSONB metadata with optimistic version check and automatic stack splitting.
    #[allow(clippy::too_many_arguments)]
    pub fn update_metadata(
        &mut self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        instance_id: InstanceId,
        expected_version: i64,
        affect_quantity: Option<i64>,
        patch: MetadataPatch,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ItemInstance> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "update_metadata",
            &json!({
                "realm_id": realm_id, "actor": actor_account, "instance_id": instance_id,
                "expected_version": expected_version, "affect_quantity": affect_quantity, "patch": &patch
            }),
        )?;
        if let Some(cached) =
            self.engine
                .check_idempotency::<ItemInstance>(realm_id, idempotency_key, &req_hash)?
        {
            return Ok(cached);
        }

        let res = (|| -> Result<ItemInstance> {
            let breakers = self.engine.realm_breakers(realm_id);
            breakers.ensure_account_not_quarantined(actor_account)?;
            let item = self
                .engine
                .items
                .get(&instance_id)
                .filter(|i| &i.realm_id == realm_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "item".to_string(),
                    entity_id: instance_id.to_string(),
                })?;
            if &item.account_id != actor_account {
                return Err(EconomyError::UnauthorizedOwner {
                    entity_id: instance_id.to_string(),
                    expected_account: item.account_id.to_string(),
                    actual_account: actor_account.to_string(),
                });
            }
            breakers.ensure_template_not_frozen(&item.template_id)?;
            if item.version != expected_version {
                return Err(EconomyError::StaleVersion {
                    entity_id: instance_id.to_string(),
                    expected: expected_version,
                    actual: item.version,
                });
            }
            item.ensure_unlocked(now)?;

            let subj = self.engine.ensure_subject(realm_id, actor_account, now);
            let tx_id = self.engine.new_tx_id(now);
            self.engine
                .emit_lazy_unlock_if_expired(&item, subj, tx_id, corr, now);

            let new_meta = apply_metadata_patch(&item.metadata, &patch);
            let qty = affect_quantity.unwrap_or(item.quantity);
            let before = Some(item_event_snapshot(&item, subj));

            if qty == item.quantity {
                let mut updated = item;
                updated.metadata = new_meta;
                updated.lock = None;
                updated.version += 1;
                self.engine.items.insert(instance_id, updated.clone());
                self.engine.record_event(
                    realm_id,
                    tx_id,
                    corr,
                    None,
                    Some(idempotency_key),
                    Some(subj.to_string()),
                    None,
                    EventSource::PlayerRpc,
                    EventType::ItemMetadataPatched,
                    None,
                    before,
                    Some(item_event_snapshot(&updated, subj)),
                    vec![
                        EntityRef::new(EntityType::Item, instance_id.to_string()),
                        EntityRef::new(EntityType::Account, subj.to_string()),
                    ],
                    now,
                );
                Ok(updated)
            } else {
                let remaining = validate_split_or_consume(instance_id, item.quantity, qty, false)?;
                let child_id = self.engine.new_instance_id(now);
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
                    quantity: qty,
                    binding_policy: item.binding_policy,
                    lock: None,
                    version: 1,
                    metadata: new_meta,
                };
                self.engine.items.insert(instance_id, parent);
                self.engine.items.insert(child_id, child.clone());
                self.engine.record_event(
                    realm_id,
                    tx_id,
                    corr,
                    None,
                    Some(idempotency_key),
                    Some(subj.to_string()),
                    None,
                    EventSource::PlayerRpc,
                    EventType::ItemMetadataPatched,
                    None,
                    before,
                    Some(json!({
                        "child": item_event_snapshot(&child, subj),
                        "parent_instance_id": instance_id
                    })),
                    vec![
                        EntityRef::new(EntityType::Item, instance_id.to_string()),
                        EntityRef::new(EntityType::Item, child_id.to_string()),
                        EntityRef::new(EntityType::Account, subj.to_string()),
                    ],
                    now,
                );
                Ok(child)
            }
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
                    Some(actor_account),
                    Some(EntityType::Item),
                    Some(instance_id.to_string()),
                    "update_metadata",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }

    /// Places a reason-tagged, reference-bound, optionally expiring custom lock on an item.
    #[allow(clippy::too_many_arguments)]
    pub fn lock_item(
        &mut self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        instance_id: InstanceId,
        kind: LockKind,
        lock_ref: LockRef,
        expires_at: Option<DateTime<Utc>>,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ItemInstance> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "lock_item",
            &json!({ "realm_id": realm_id, "actor": actor_account, "instance_id": instance_id, "kind": &kind, "lock_ref": &lock_ref, "expires_at": expires_at }),
        )?;
        if let Some(cached) =
            self.engine
                .check_idempotency::<ItemInstance>(realm_id, idempotency_key, &req_hash)?
        {
            return Ok(cached);
        }

        let res = (|| -> Result<ItemInstance> {
            let breakers = self.engine.realm_breakers(realm_id);
            breakers.ensure_account_not_quarantined(actor_account)?;
            if kind == LockKind::Trade || kind == LockKind::Auction {
                return Err(EconomyError::InvalidInput {
                    field: "lock_kind".to_string(),
                    reason: "use add_trade_item or create_auction to place trade/auction locks"
                        .to_string(),
                });
            }
            if let Some(exp) = expires_at
                && exp <= now
            {
                return Err(EconomyError::InvalidInput {
                    field: "expires_at".to_string(),
                    reason: "lock expiration must be in the future".to_string(),
                });
            }
            let item = self
                .engine
                .items
                .get(&instance_id)
                .filter(|i| &i.realm_id == realm_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "item".to_string(),
                    entity_id: instance_id.to_string(),
                })?;
            if &item.account_id != actor_account {
                return Err(EconomyError::UnauthorizedOwner {
                    entity_id: instance_id.to_string(),
                    expected_account: item.account_id.to_string(),
                    actual_account: actor_account.to_string(),
                });
            }
            breakers.ensure_template_not_frozen(&item.template_id)?;
            item.ensure_unlocked(now)?;

            let subj = self.engine.ensure_subject(realm_id, actor_account, now);
            let tx_id = self.engine.new_tx_id(now);
            self.engine
                .emit_lazy_unlock_if_expired(&item, subj, tx_id, corr, now);
            let mut updated = item;
            updated.lock = Some(ItemLock {
                kind,
                lock_ref,
                expires_at,
            });
            updated.version += 1;
            self.engine.items.insert(instance_id, updated.clone());
            self.engine.record_event(
                realm_id,
                tx_id,
                corr,
                None,
                Some(idempotency_key),
                Some(subj.to_string()),
                None,
                EventSource::PlayerRpc,
                EventType::ItemLocked,
                None,
                None,
                Some(item_event_snapshot(&updated, subj)),
                vec![
                    EntityRef::new(EntityType::Item, instance_id.to_string()),
                    EntityRef::new(EntityType::Account, subj.to_string()),
                ],
                now,
            );
            Ok(updated)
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
                    Some(actor_account),
                    Some(EntityType::Item),
                    Some(instance_id.to_string()),
                    "lock_item",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }

    /// Releases a non-trade lock when `lock_ref` matches the stored lock owner.
    pub fn unlock_item(
        &mut self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        instance_id: InstanceId,
        lock_ref: &LockRef,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ItemInstance> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "unlock_item",
            &json!({ "realm_id": realm_id, "actor": actor_account, "instance_id": instance_id, "lock_ref": lock_ref }),
        )?;
        if let Some(cached) =
            self.engine
                .check_idempotency::<ItemInstance>(realm_id, idempotency_key, &req_hash)?
        {
            return Ok(cached);
        }

        let res = (|| -> Result<ItemInstance> {
            let breakers = self.engine.realm_breakers(realm_id);
            breakers.ensure_account_not_quarantined(actor_account)?;
            let item = self
                .engine
                .items
                .get(&instance_id)
                .filter(|i| &i.realm_id == realm_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "item".to_string(),
                    entity_id: instance_id.to_string(),
                })?;
            if &item.account_id != actor_account {
                return Err(EconomyError::UnauthorizedOwner {
                    entity_id: instance_id.to_string(),
                    expected_account: item.account_id.to_string(),
                    actual_account: actor_account.to_string(),
                });
            }
            breakers.ensure_template_not_frozen(&item.template_id)?;
            let active = item
                .active_lock_at(now)
                .ok_or(EconomyError::ItemNotLocked { instance_id })?;
            if active.kind == LockKind::Trade
                || active.kind == LockKind::Auction
                || &active.lock_ref != lock_ref
            {
                return Err(EconomyError::LockOwnerMismatch {
                    instance_id,
                    expected_ref: active.lock_ref.to_string(),
                    actual_ref: lock_ref.to_string(),
                });
            }
            let subj = self.engine.ensure_subject(realm_id, actor_account, now);
            let mut updated = item;
            updated.lock = None;
            updated.version += 1;
            self.engine.items.insert(instance_id, updated.clone());
            let tx_id = self.engine.new_tx_id(now);
            self.engine.record_event(
                realm_id,
                tx_id,
                corr,
                None,
                Some(idempotency_key),
                Some(subj.to_string()),
                None,
                EventSource::PlayerRpc,
                EventType::ItemUnlocked,
                None,
                None,
                Some(item_event_snapshot(&updated, subj)),
                vec![
                    EntityRef::new(EntityType::Item, instance_id.to_string()),
                    EntityRef::new(EntityType::Account, subj.to_string()),
                ],
                now,
            );
            Ok(updated)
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
                    Some(actor_account),
                    Some(EntityType::Item),
                    Some(instance_id.to_string()),
                    "unlock_item",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }

    /// Atomically transfers currency using spend-priority splitting, preserving exact source
    /// `(bucket, expires_at)` on recipient accounts and rejecting self-transfers.
    #[allow(clippy::too_many_arguments)]
    pub fn transfer_currency(
        &mut self,
        realm_id: &RealmId,
        from_account: &AccountId,
        from_character: Option<CharacterId>,
        to_account: &AccountId,
        to_character: Option<CharacterId>,
        currency_id: &CurrencyId,
        amount: i64,
        priority: SpendPriority,
        idempotency_key: &IdempotencyKey,
    ) -> Result<CurrencyTransferResult> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "transfer_currency",
            &json!({
                "realm_id": realm_id, "from": from_account, "from_char": from_character,
                "to": to_account, "to_char": to_character, "currency": currency_id,
                "amount": amount, "priority": priority
            }),
        )?;
        if let Some(cached) = self.engine.check_idempotency::<CurrencyTransferResult>(
            realm_id,
            idempotency_key,
            &req_hash,
        )? {
            return Ok(cached);
        }

        let res = (|| -> Result<CurrencyTransferResult> {
            if from_account == to_account && from_character == to_character {
                return Err(EconomyError::InvalidInput {
                    field: "to_account".to_string(),
                    reason: "cannot transfer currency to the exact same account and character"
                        .to_string(),
                });
            }
            let breakers = self.engine.realm_breakers(realm_id);
            breakers.ensure_account_not_quarantined(from_account)?;

            let from_subj = self.engine.ensure_subject(realm_id, from_account, now);
            let to_subj = self.engine.ensure_subject(realm_id, to_account, now);
            let from_owner_str = from_subj.to_string();
            let to_owner_str = to_subj.to_string();
            let to_owner_id = AccountId::new(to_owner_str.clone())?;

            let sender_accounts: Vec<CurrencyAccount> = self
                .engine
                .currency_accounts
                .values()
                .filter(|a| {
                    &a.realm_id == realm_id
                        && a.account_id.as_str() == from_owner_str
                        && a.character_id == from_character
                        && &a.currency_id == currency_id
                })
                .cloned()
                .collect();

            let splits = plan_spend_split(
                &sender_accounts,
                from_account,
                currency_id,
                amount,
                priority,
                now,
            )?;

            // Credit recipient matching exact (bucket, expires_at) of each debited leg (prevents laundering).
            let mut postings = Vec::with_capacity(splits.len() * 2);
            for leg in splits {
                let to_key = player_currency_account_key(
                    realm_id,
                    &to_owner_str,
                    to_character.as_ref(),
                    currency_id,
                    leg.bucket,
                    leg.expires_at,
                );
                self.engine.ensure_currency_account(
                    to_key.clone(),
                    realm_id,
                    &to_owner_id,
                    to_character.clone(),
                    currency_id,
                    leg.bucket,
                    leg.expires_at,
                    false,
                );
                postings.push(CurrencyPosting {
                    account_key: leg.source_account_key,
                    delta: -leg.amount,
                });
                postings.push(CurrencyPosting {
                    account_key: to_key,
                    delta: leg.amount,
                });
            }
            self.engine
                .apply_postings(realm_id, currency_id, &postings)?;

            let tx_id = self.engine.new_tx_id(now);
            self.engine.record_event(
                realm_id,
                tx_id,
                corr,
                None,
                Some(idempotency_key),
                Some(from_owner_str.clone()),
                from_character,
                EventSource::PlayerRpc,
                EventType::CurrencyTransferred,
                None,
                None,
                Some(
                    json!({ "currency_id": currency_id, "amount": amount, "postings": &postings }),
                ),
                vec![
                    EntityRef::new(EntityType::Account, from_owner_str),
                    EntityRef::new(EntityType::Account, to_owner_str),
                ],
                now,
            );
            Ok(CurrencyTransferResult { tx_id, postings })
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
                    Some(from_account),
                    Some(EntityType::Account),
                    Some(from_account.to_string()),
                    "transfer_currency",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }

    /// Opens a revision-locked P2P trade session enforcing open-trade caps and circuit breakers.
    #[allow(clippy::too_many_arguments)]
    pub fn open_trade(
        &mut self,
        realm_id: &RealmId,
        initiator_account: &AccountId,
        initiator_character: Option<CharacterId>,
        counterparty_account: &AccountId,
        counterparty_character: Option<CharacterId>,
        ttl: Duration,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        let recv = self.engine.config.default_trade_receive_container.clone();
        self.open_trade_with_containers(
            realm_id,
            initiator_account,
            initiator_character,
            recv.clone(),
            counterparty_account,
            counterparty_character,
            recv,
            ttl,
            idempotency_key,
        )
    }

    /// Opens a P2P trade with explicit destination receive containers per participant.
    #[allow(clippy::too_many_arguments)]
    pub fn open_trade_with_containers(
        &mut self,
        realm_id: &RealmId,
        initiator_account: &AccountId,
        initiator_character: Option<CharacterId>,
        initiator_receive_container: ContainerId,
        counterparty_account: &AccountId,
        counterparty_character: Option<CharacterId>,
        counterparty_receive_container: ContainerId,
        ttl: Duration,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "open_trade",
            &json!({
                "realm_id": realm_id, "init": initiator_account, "init_char": initiator_character,
                "init_recv": &initiator_receive_container,
                "other": counterparty_account, "other_char": counterparty_character,
                "other_recv": &counterparty_receive_container, "ttl_ms": ttl.num_milliseconds()
            }),
        )?;
        if let Some(cached) =
            self.engine
                .check_idempotency::<TradeSession>(realm_id, idempotency_key, &req_hash)?
        {
            return Ok(cached);
        }

        let res = (|| -> Result<TradeSession> {
            let breakers = self.engine.realm_breakers(realm_id);
            breakers.ensure_trading_open()?;
            breakers.ensure_account_not_quarantined(initiator_account)?;
            breakers.ensure_account_not_quarantined(counterparty_account)?;

            let cap = self.engine.config.max_open_trades_per_character;
            let init_open = self.engine.count_open_trades_for(
                realm_id,
                initiator_account,
                initiator_character.as_ref(),
                now,
            );
            if init_open >= cap {
                return Err(EconomyError::CapExceeded {
                    cap: "max_open_trades".to_string(),
                    limit: cap,
                    current: init_open + 1,
                });
            }
            let other_open = self.engine.count_open_trades_for(
                realm_id,
                counterparty_account,
                counterparty_character.as_ref(),
                now,
            );
            if other_open >= cap {
                return Err(EconomyError::CapExceeded {
                    cap: "max_open_trades".to_string(),
                    limit: cap,
                    current: other_open + 1,
                });
            }

            let trade_id = self.engine.new_trade_id(now);
            let session = TradeSession::open(
                trade_id,
                realm_id.clone(),
                initiator_account.clone(),
                initiator_character.clone(),
                initiator_receive_container,
                counterparty_account.clone(),
                counterparty_character,
                counterparty_receive_container,
                now,
                now + ttl,
            )?;
            let init_subj = self.engine.ensure_subject(realm_id, initiator_account, now);
            let other_subj = self
                .engine
                .ensure_subject(realm_id, counterparty_account, now);
            self.engine.trades.insert(trade_id, session.clone());
            let tx_id = self.engine.new_tx_id(now);
            self.engine.record_event(
                realm_id,
                tx_id,
                corr,
                None,
                Some(idempotency_key),
                Some(init_subj.to_string()),
                initiator_character,
                EventSource::PlayerRpc,
                EventType::TradeOpened,
                None,
                None,
                Some(trade_event_snapshot(&session, init_subj, other_subj)),
                vec![
                    EntityRef::new(EntityType::Trade, trade_id.to_string()),
                    EntityRef::new(EntityType::Account, init_subj.to_string()),
                    EntityRef::new(EntityType::Account, other_subj.to_string()),
                ],
                now,
            );
            Ok(session)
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
                    Some(initiator_account),
                    Some(EntityType::Account),
                    Some(initiator_account.to_string()),
                    "open_trade",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }

    /// Adds an item to a trade session, locking it, bumping revision, and emitting revision/unconfirm events.
    pub fn add_trade_item(
        &mut self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        trade_id: TradeId,
        instance_id: InstanceId,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "add_trade_item",
            &json!({ "realm_id": realm_id, "actor": actor_account, "trade_id": trade_id, "instance_id": instance_id }),
        )?;
        if let Some(cached) =
            self.engine
                .check_idempotency::<TradeSession>(realm_id, idempotency_key, &req_hash)?
        {
            return Ok(cached);
        }

        let res = (|| -> Result<TradeSession> {
            let breakers = self.engine.realm_breakers(realm_id);
            breakers.ensure_trading_open()?;
            breakers.ensure_account_not_quarantined(actor_account)?;

            let mut trade = self
                .engine
                .trades
                .get(&trade_id)
                .filter(|t| &t.realm_id == realm_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "trade".to_string(),
                    entity_id: trade_id.to_string(),
                })?;
            let is_init = trade.side_index(actor_account)?;
            let actor_char = if is_init {
                trade.initiator.character_id.clone()
            } else {
                trade.counterparty.character_id.clone()
            };
            let counterparty = trade.other_side(actor_account)?.clone();
            let item = self
                .engine
                .items
                .get(&instance_id)
                .filter(|i| &i.realm_id == realm_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "item".to_string(),
                    entity_id: instance_id.to_string(),
                })?;
            if &item.account_id != actor_account || item.character_id != actor_char {
                return Err(EconomyError::UnauthorizedOwner {
                    entity_id: instance_id.to_string(),
                    expected_account: item.account_id.to_string(),
                    actual_account: actor_account.to_string(),
                });
            }
            item.ensure_unlocked(now)?;
            breakers.ensure_template_not_frozen(&item.template_id)?;
            let rule = self
                .engine
                .template_rules
                .get(&(realm_id.clone(), item.template_id.clone()));
            validate_transfer_binding(
                &item,
                &counterparty.account_id,
                counterparty.character_id.as_ref(),
                rule,
            )?;

            let mutation = trade.add_item(actor_account, instance_id, now)?;
            let mut locked_item = item;
            locked_item.lock = Some(ItemLock {
                kind: LockKind::Trade,
                lock_ref: LockRef::new(trade_id.to_string())?,
                expires_at: None,
            });
            locked_item.version += 1;

            self.engine.items.insert(instance_id, locked_item);
            self.engine.trades.insert(trade_id, trade.clone());

            let actor_subj = self.engine.ensure_subject(realm_id, actor_account, now);
            let tx_id = self.engine.new_tx_id(now);
            let parent_ev = self.engine.record_event(
                realm_id,
                tx_id,
                corr,
                None,
                Some(idempotency_key),
                Some(actor_subj.to_string()),
                actor_char,
                EventSource::PlayerRpc,
                EventType::TradeItemAdded,
                None,
                Some(json!({ "revision": mutation.old_revision })),
                Some(json!({ "revision": mutation.new_revision, "instance_id": instance_id })),
                vec![
                    EntityRef::new(EntityType::Trade, trade_id.to_string()),
                    EntityRef::new(EntityType::Item, instance_id.to_string()),
                    EntityRef::new(EntityType::Account, actor_subj.to_string()),
                ],
                now,
            );
            self.engine.record_trade_revision_events(
                realm_id,
                trade_id,
                actor_subj,
                tx_id,
                corr,
                parent_ev,
                Some(idempotency_key),
                mutation,
                now,
            );
            Ok(trade)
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
                    Some(actor_account),
                    Some(EntityType::Trade),
                    Some(trade_id.to_string()),
                    "add_trade_item",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }

    /// Removes an offered item from a trade, enforcing breakers, unlocking it, and bumping revision.
    pub fn remove_trade_item(
        &mut self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        trade_id: TradeId,
        instance_id: InstanceId,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "remove_trade_item",
            &json!({ "realm_id": realm_id, "actor": actor_account, "trade_id": trade_id, "instance_id": instance_id }),
        )?;
        if let Some(cached) =
            self.engine
                .check_idempotency::<TradeSession>(realm_id, idempotency_key, &req_hash)?
        {
            return Ok(cached);
        }

        let res = (|| -> Result<TradeSession> {
            let breakers = self.engine.realm_breakers(realm_id);
            breakers.ensure_trading_open()?;
            breakers.ensure_account_not_quarantined(actor_account)?;
            let mut trade = self
                .engine
                .trades
                .get(&trade_id)
                .filter(|t| &t.realm_id == realm_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "trade".to_string(),
                    entity_id: trade_id.to_string(),
                })?;
            let mutation = trade.remove_item(actor_account, instance_id, now)?;
            if let Some(item) = self.engine.items.get_mut(&instance_id) {
                item.lock = None;
                item.version += 1;
            }
            self.engine.trades.insert(trade_id, trade.clone());

            let actor_subj = self.engine.ensure_subject(realm_id, actor_account, now);
            let tx_id = self.engine.new_tx_id(now);
            let parent_ev = self.engine.record_event(
                realm_id,
                tx_id,
                corr,
                None,
                Some(idempotency_key),
                Some(actor_subj.to_string()),
                None,
                EventSource::PlayerRpc,
                EventType::TradeItemRemoved,
                None,
                Some(json!({ "revision": mutation.old_revision })),
                Some(json!({ "revision": mutation.new_revision, "instance_id": instance_id })),
                vec![
                    EntityRef::new(EntityType::Trade, trade_id.to_string()),
                    EntityRef::new(EntityType::Item, instance_id.to_string()),
                    EntityRef::new(EntityType::Account, actor_subj.to_string()),
                ],
                now,
            );
            self.engine.record_trade_revision_events(
                realm_id,
                trade_id,
                actor_subj,
                tx_id,
                corr,
                parent_ev,
                Some(idempotency_key),
                mutation,
                now,
            );
            Ok(trade)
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
                    Some(actor_account),
                    Some(EntityType::Trade),
                    Some(trade_id.to_string()),
                    "remove_trade_item",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }

    /// Sets escrowed currency offered by `actor_account` on `trade_id`, tracking exact bucket legs.
    #[allow(clippy::too_many_arguments)]
    pub fn set_trade_currency(
        &mut self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        trade_id: TradeId,
        currency_id: &CurrencyId,
        amount: i64,
        priority: SpendPriority,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "set_trade_currency",
            &json!({ "realm_id": realm_id, "actor": actor_account, "trade_id": trade_id, "currency": currency_id, "amount": amount, "priority": priority }),
        )?;
        if let Some(cached) =
            self.engine
                .check_idempotency::<TradeSession>(realm_id, idempotency_key, &req_hash)?
        {
            return Ok(cached);
        }

        let res = (|| -> Result<TradeSession> {
            let breakers = self.engine.realm_breakers(realm_id);
            breakers.ensure_trading_open()?;
            breakers.ensure_account_not_quarantined(actor_account)?;

            let mut trade = self
                .engine
                .trades
                .get(&trade_id)
                .filter(|t| &t.realm_id == realm_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "trade".to_string(),
                    entity_id: trade_id.to_string(),
                })?;
            let is_init = trade.side_index(actor_account)?;
            let actor_char = if is_init {
                trade.initiator.character_id.clone()
            } else {
                trade.counterparty.character_id.clone()
            };
            let (prev_amt, mutation) =
                trade.set_currency(actor_account, currency_id.clone(), amount, now)?;

            let actor_subj = self.engine.ensure_subject(realm_id, actor_account, now);
            let actor_owner_str = actor_subj.to_string();
            let delta = amount - prev_amt;
            let escrow_key = escrow_trade_account_key(realm_id, trade_id, currency_id);
            let escrow_owner = AccountId::new("escrow")?;
            self.engine.ensure_currency_account(
                escrow_key.clone(),
                realm_id,
                &escrow_owner,
                None,
                currency_id,
                CurrencyBucket::Free,
                None,
                false,
            );

            if delta > 0 {
                let sender_accounts: Vec<CurrencyAccount> = self
                    .engine
                    .currency_accounts
                    .values()
                    .filter(|a| {
                        &a.realm_id == realm_id
                            && a.account_id.as_str() == actor_owner_str
                            && a.character_id == actor_char
                            && &a.currency_id == currency_id
                    })
                    .cloned()
                    .collect();
                let splits = plan_spend_split(
                    &sender_accounts,
                    actor_account,
                    currency_id,
                    delta,
                    priority,
                    now,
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
                self.engine
                    .apply_postings(realm_id, currency_id, &postings)?;

                let side = if is_init {
                    &mut trade.initiator
                } else {
                    &mut trade.counterparty
                };
                add_escrow_legs(
                    side.escrow_legs.entry(currency_id.clone()).or_default(),
                    &splits,
                )?;
            } else if delta < 0 {
                let refund = -delta;
                let side = if is_init {
                    &mut trade.initiator
                } else {
                    &mut trade.counterparty
                };
                let legs_entry = side.escrow_legs.entry(currency_id.clone()).or_default();
                let refund_legs = take_refund_legs(legs_entry, refund)?;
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
                self.engine
                    .apply_postings(realm_id, currency_id, &postings)?;
            }

            self.engine.trades.insert(trade_id, trade.clone());
            let tx_id = self.engine.new_tx_id(now);
            let parent_ev = self.engine.record_event(
                realm_id,
                tx_id,
                corr,
                None,
                Some(idempotency_key),
                Some(actor_owner_str),
                actor_char,
                EventSource::PlayerRpc,
                EventType::TradeCurrencySet,
                None,
                Some(json!({ "amount": prev_amt, "revision": mutation.old_revision })),
                Some(json!({ "amount": amount, "currency_id": currency_id, "revision": mutation.new_revision })),
                vec![
                    EntityRef::new(EntityType::Trade, trade_id.to_string()),
                    EntityRef::new(EntityType::Account, actor_subj.to_string()),
                ],
                now,
            );
            self.engine.record_trade_revision_events(
                realm_id,
                trade_id,
                actor_subj,
                tx_id,
                corr,
                parent_ev,
                Some(idempotency_key),
                mutation,
                now,
            );
            Ok(trade)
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
                    Some(actor_account),
                    Some(EntityType::Trade),
                    Some(trade_id.to_string()),
                    "set_trade_currency",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }

    /// Confirms `actor_account`'s side for `expected_revision`.
    pub fn confirm_trade(
        &mut self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        trade_id: TradeId,
        expected_revision: i64,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "confirm_trade",
            &json!({ "realm_id": realm_id, "actor": actor_account, "trade_id": trade_id, "expected_revision": expected_revision }),
        )?;
        if let Some(cached) =
            self.engine
                .check_idempotency::<TradeSession>(realm_id, idempotency_key, &req_hash)?
        {
            return Ok(cached);
        }

        let res = (|| -> Result<TradeSession> {
            let breakers = self.engine.realm_breakers(realm_id);
            breakers.ensure_trading_open()?;
            breakers.ensure_account_not_quarantined(actor_account)?;

            let mut trade = self
                .engine
                .trades
                .get(&trade_id)
                .filter(|t| &t.realm_id == realm_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "trade".to_string(),
                    entity_id: trade_id.to_string(),
                })?;
            trade.confirm(actor_account, expected_revision, now)?;
            self.engine.trades.insert(trade_id, trade.clone());

            let actor_subj = self.engine.ensure_subject(realm_id, actor_account, now);
            let tx_id = self.engine.new_tx_id(now);
            self.engine.record_event(
                realm_id,
                tx_id,
                corr,
                None,
                Some(idempotency_key),
                Some(actor_subj.to_string()),
                None,
                EventSource::PlayerRpc,
                EventType::TradeConfirmed,
                None,
                None,
                Some(json!({
                    "revision": trade.revision,
                    "both_confirmed": trade.initiator.confirmed && trade.counterparty.confirmed
                })),
                vec![
                    EntityRef::new(EntityType::Trade, trade_id.to_string()),
                    EntityRef::new(EntityType::Account, actor_subj.to_string()),
                ],
                now,
            );
            Ok(trade)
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
                    Some(actor_account),
                    Some(EntityType::Trade),
                    Some(trade_id.to_string()),
                    "confirm_trade",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }

    /// Prepares a TOCTOU-safe optimistic trade commit token (holds zero locks across FFI).
    pub fn prepare_trade_commit(
        &mut self,
        realm_id: &RealmId,
        trade_id: TradeId,
        expected_revision: i64,
    ) -> Result<PreparedTradeCommitToken> {
        let now = self.engine.clock.now();
        let breakers = self.engine.realm_breakers(realm_id);
        breakers.ensure_trading_open()?;
        let trade = self
            .engine
            .trades
            .get(&trade_id)
            .filter(|t| &t.realm_id == realm_id)
            .cloned()
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "trade".to_string(),
                entity_id: trade_id.to_string(),
            })?;
        trade.validate_commit(expected_revision, now)?;

        let mut item_versions = BTreeMap::new();
        for &iid in trade
            .initiator
            .item_offers
            .iter()
            .chain(trade.counterparty.item_offers.iter())
        {
            let item = self
                .engine
                .items
                .get(&iid)
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "item".to_string(),
                    entity_id: iid.to_string(),
                })?;
            item_versions.insert(iid, item.version);
        }

        let token_id = self.engine.new_prepared_token_id(now);
        Ok(PreparedTradeCommitToken {
            token_id,
            realm_id: realm_id.clone(),
            trade_id,
            expected_revision,
            item_versions,
            issued_at: now,
            expires_at: now + self.engine.config.prepared_token_ttl,
        })
    }

    /// Atomically commits a confirmed trade at `expected_revision`.
    pub fn commit_trade(
        &mut self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        trade_id: TradeId,
        expected_revision: i64,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        self.commit_trade_inner(
            realm_id,
            actor_account,
            trade_id,
            expected_revision,
            None,
            idempotency_key,
        )
    }

    /// Commits a prepared trade token after external FFI validation.
    pub fn commit_prepared_trade(
        &mut self,
        actor_account: &AccountId,
        token: &PreparedTradeCommitToken,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        let now = self.engine.clock.now();
        token.ensure_valid_at(now)?;
        self.commit_trade_inner(
            &token.realm_id,
            actor_account,
            token.trade_id,
            token.expected_revision,
            Some(&token.item_versions),
            idempotency_key,
        )
    }

    fn commit_trade_inner(
        &mut self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        trade_id: TradeId,
        expected_revision: i64,
        expected_item_versions: Option<&BTreeMap<InstanceId, i64>>,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "commit_trade",
            &json!({ "realm_id": realm_id, "actor": actor_account, "trade_id": trade_id, "expected_revision": expected_revision }),
        )?;
        if let Some(cached) =
            self.engine
                .check_idempotency::<TradeSession>(realm_id, idempotency_key, &req_hash)?
        {
            return Ok(cached);
        }

        let res = (|| -> Result<TradeSession> {
            let breakers = self.engine.realm_breakers(realm_id);
            breakers.ensure_trading_open()?;
            let mut trade = self
                .engine
                .trades
                .get(&trade_id)
                .filter(|t| &t.realm_id == realm_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "trade".to_string(),
                    entity_id: trade_id.to_string(),
                })?;
            let _ = trade.side_index(actor_account)?;
            breakers.ensure_account_not_quarantined(&trade.initiator.account_id)?;
            breakers.ensure_account_not_quarantined(&trade.counterparty.account_id)?;
            trade.validate_commit(expected_revision, now)?;

            for (side, recipient) in [
                (&trade.initiator, &trade.counterparty),
                (&trade.counterparty, &trade.initiator),
            ] {
                for &iid in &side.item_offers {
                    let item =
                        self.engine
                            .items
                            .get(&iid)
                            .ok_or_else(|| EconomyError::NotFound {
                                entity_type: "item".to_string(),
                                entity_id: iid.to_string(),
                            })?;
                    if let Some(vers) = expected_item_versions
                        && let Some(&ev) = vers.get(&iid)
                        && item.version != ev
                    {
                        return Err(EconomyError::StaleVersion {
                            entity_id: iid.to_string(),
                            expected: ev,
                            actual: item.version,
                        });
                    }
                    breakers.ensure_template_not_frozen(&item.template_id)?;
                    let rule = self
                        .engine
                        .template_rules
                        .get(&(realm_id.clone(), item.template_id.clone()));
                    validate_transfer_binding(
                        item,
                        &recipient.account_id,
                        recipient.character_id.as_ref(),
                        rule,
                    )?;
                }
            }

            let init_subj = self
                .engine
                .ensure_subject(realm_id, &trade.initiator.account_id, now);
            let other_subj =
                self.engine
                    .ensure_subject(realm_id, &trade.counterparty.account_id, now);
            let actor_subj = self.engine.ensure_subject(realm_id, actor_account, now);

            let mut touched_refs = vec![
                EntityRef::new(EntityType::Trade, trade_id.to_string()),
                EntityRef::new(EntityType::Account, init_subj.to_string()),
                EntityRef::new(EntityType::Account, other_subj.to_string()),
            ];

            // Swap item ownership into recipient's receive_container and unlock, capturing GDPR-safe item moves.
            let mut item_moves = Vec::new();
            for (side, recipient, from_subj, to_subj) in [
                (&trade.initiator, &trade.counterparty, init_subj, other_subj),
                (&trade.counterparty, &trade.initiator, other_subj, init_subj),
            ] {
                for &iid in &side.item_offers {
                    if let Some(item) = self.engine.items.get_mut(&iid) {
                        let valuation_bucket = item
                            .metadata
                            .get("valuation_bucket")
                            .and_then(Value::as_str)
                            .unwrap_or("default")
                            .to_string();
                        let appraised_value =
                            item.metadata.get("appraised_value").and_then(Value::as_i64);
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
                        }));
                        item.account_id = recipient.account_id.clone();
                        item.character_id = recipient.character_id.clone();
                        item.container_id = recipient.receive_container.clone();
                        item.lock = None;
                        item.version += 1;
                    }
                    touched_refs.push(EntityRef::new(EntityType::Item, iid.to_string()));
                }
            }

            // Settle escrowed currencies preserving original (bucket, expires_at) per leg!
            let mut currency_transfers = Vec::new();
            for (sender, recipient, sender_subj, recipient_subj) in [
                (&trade.initiator, &trade.counterparty, init_subj, other_subj),
                (&trade.counterparty, &trade.initiator, other_subj, init_subj),
            ] {
                let recip_owner_str = recipient_subj.to_string();
                let recip_owner_id = AccountId::new(recip_owner_str.clone())?;
                for (cur, legs) in &sender.escrow_legs {
                    let total: i64 = legs.iter().map(|l| l.amount).sum();
                    if total <= 0 {
                        continue;
                    }
                    let escrow_key = escrow_trade_account_key(realm_id, trade_id, cur);
                    let mut postings = Vec::with_capacity(legs.len() + 1);
                    postings.push(CurrencyPosting {
                        account_key: escrow_key,
                        delta: -total,
                    });
                    for leg in legs {
                        let to_key = player_currency_account_key(
                            realm_id,
                            &recip_owner_str,
                            recipient.character_id.as_ref(),
                            cur,
                            leg.bucket,
                            leg.expires_at,
                        );
                        self.engine.ensure_currency_account(
                            to_key.clone(),
                            realm_id,
                            &recip_owner_id,
                            recipient.character_id.clone(),
                            cur,
                            leg.bucket,
                            leg.expires_at,
                            false,
                        );
                        currency_transfers.push(json!({
                            "currency_id": cur,
                            "from_subject_id": sender_subj,
                            "to_subject_id": recipient_subj,
                            "from_account_key": &leg.source_account_key,
                            "to_account_key": &to_key,
                            "amount": leg.amount,
                        }));
                        postings.push(CurrencyPosting {
                            account_key: to_key,
                            delta: leg.amount,
                        });
                    }
                    self.engine.apply_postings(realm_id, cur, &postings)?;
                }
            }

            trade.status = TradeStatus::Committed;
            trade.initiator.escrow_legs.clear();
            trade.counterparty.escrow_legs.clear();
            self.engine.trades.insert(trade_id, trade.clone());

            let mut after_snapshot = trade_event_snapshot(&trade, init_subj, other_subj);
            if let Some(obj) = after_snapshot.as_object_mut() {
                obj.insert("item_moves".to_string(), json!(item_moves));
                obj.insert("currency_transfers".to_string(), json!(currency_transfers));
            }

            let tx_id = self.engine.new_tx_id(now);
            self.engine.record_event(
                realm_id,
                tx_id,
                corr,
                None,
                Some(idempotency_key),
                Some(actor_subj.to_string()),
                None,
                EventSource::PlayerRpc,
                EventType::TradeCommitted,
                None,
                Some(json!({ "status": "open", "revision": trade.revision })),
                Some(after_snapshot),
                touched_refs,
                now,
            );
            Ok(trade)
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
                    Some(actor_account),
                    Some(EntityType::Trade),
                    Some(trade_id.to_string()),
                    "commit_trade",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }

    /// Cancels an open trade, releasing locked items and refunding escrowed currencies to originating buckets.
    pub fn cancel_trade(
        &mut self,
        realm_id: &RealmId,
        actor_account: &AccountId,
        trade_id: TradeId,
        idempotency_key: &IdempotencyKey,
    ) -> Result<TradeSession> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "cancel_trade",
            &json!({ "realm_id": realm_id, "actor": actor_account, "trade_id": trade_id }),
        )?;
        if let Some(cached) =
            self.engine
                .check_idempotency::<TradeSession>(realm_id, idempotency_key, &req_hash)?
        {
            return Ok(cached);
        }

        let res = (|| -> Result<TradeSession> {
            let trade = self
                .engine
                .trades
                .get(&trade_id)
                .filter(|t| &t.realm_id == realm_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "trade".to_string(),
                    entity_id: trade_id.to_string(),
                })?;
            let _ = trade.side_index(actor_account)?;
            if trade.status != TradeStatus::Open {
                return Err(EconomyError::InvalidTradeState {
                    trade_id,
                    state: trade.status,
                    action: "cancel_trade".to_string(),
                });
            }
            let actor_subj = self.engine.ensure_subject(realm_id, actor_account, now);
            let tx_id = self.engine.new_tx_id(now);
            self.engine.release_trade_escrow_and_locks(
                &trade,
                TradeStatus::Cancelled,
                EventType::TradeCancelled,
                EventSource::PlayerRpc,
                Some(actor_subj),
                tx_id,
                corr,
                Some(idempotency_key),
                now,
            )?;
            self.engine
                .trades
                .get(&trade_id)
                .cloned()
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "trade".to_string(),
                    entity_id: trade_id.to_string(),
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
                    Some(actor_account),
                    Some(EntityType::Trade),
                    Some(trade_id.to_string()),
                    "cancel_trade",
                    &err,
                    now,
                );
                Err(err)
            }
        }
    }
}

/// Audited admin-only operations requiring [`AdminContext`] (`operator_id` + `reason`).
pub struct MemoryAdminOps<'a> {
    engine: &'a mut MemoryEngine,
}

impl MemoryAdminOps<'_> {
    /// Mints a new item stack into an account/container.
    #[allow(clippy::too_many_arguments)]
    pub fn mint_item(
        &mut self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        template_id: TemplateId,
        account_id: AccountId,
        character_id: Option<CharacterId>,
        container_id: ContainerId,
        quantity: i64,
        binding_policy: BindingPolicy,
        metadata: Value,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ItemInstance> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "admin_mint_item",
            &json!({
                "realm_id": realm_id, "template_id": &template_id, "account_id": &account_id,
                "character_id": &character_id, "container_id": &container_id, "quantity": quantity,
                "binding_policy": binding_policy, "metadata": &metadata
            }),
        )?;
        if let Some(cached) =
            self.engine
                .check_idempotency::<ItemInstance>(realm_id, idempotency_key, &req_hash)?
        {
            return Ok(cached);
        }

        let rule = self
            .engine
            .template_rules
            .get(&(realm_id.clone(), template_id.clone()));
        validate_new_or_growing_stack(rule, quantity, true)?;
        let effective_binding = match rule {
            Some(r) => binding_policy.stricter(r.binding_policy),
            None => binding_policy,
        };

        let instance_id = self.engine.new_instance_id(now);
        let item = ItemInstance {
            instance_id,
            realm_id: realm_id.clone(),
            template_id,
            account_id: account_id.clone(),
            character_id,
            container_id,
            quantity,
            binding_policy: effective_binding,
            lock: None,
            version: 1,
            metadata,
        };
        let subj = self.engine.ensure_subject(realm_id, &account_id, now);
        self.engine.items.insert(instance_id, item.clone());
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
            EventType::ItemMinted,
            Some(ctx.reason.clone()),
            None,
            Some(item_event_snapshot(&item, subj)),
            vec![
                EntityRef::new(EntityType::Item, instance_id.to_string()),
                EntityRef::new(EntityType::Account, subj.to_string()),
            ],
            now,
        );
        self.engine
            .store_idempotency(realm_id, idempotency_key, req_hash, &item, now)?;
        Ok(item)
    }

    /// Burns part or all of an unlocked item stack (works on grandfathered/retired stacks).
    pub fn burn_item(
        &mut self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        instance_id: InstanceId,
        quantity: i64,
        idempotency_key: &IdempotencyKey,
    ) -> Result<Option<ItemInstance>> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "admin_burn_item",
            &json!({ "realm_id": realm_id, "instance_id": instance_id, "quantity": quantity }),
        )?;
        if let Some(cached) = self.engine.check_idempotency::<Option<ItemInstance>>(
            realm_id,
            idempotency_key,
            &req_hash,
        )? {
            return Ok(cached);
        }

        let item = self
            .engine
            .items
            .get(&instance_id)
            .filter(|i| &i.realm_id == realm_id)
            .cloned()
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "item".to_string(),
                entity_id: instance_id.to_string(),
            })?;
        item.ensure_unlocked(now)?;
        let remaining = validate_split_or_consume(instance_id, item.quantity, quantity, true)?;
        let subj = self.engine.ensure_subject(realm_id, &item.account_id, now);
        let tx_id = self.engine.new_tx_id(now);
        self.engine
            .emit_lazy_unlock_if_expired(&item, subj, tx_id, corr, now);
        let before = Some(item_event_snapshot(&item, subj));

        let result = if remaining == 0 {
            self.engine.items.remove(&instance_id);
            None
        } else {
            let mut updated = item;
            updated.quantity = remaining;
            updated.lock = None;
            updated.version += 1;
            self.engine.items.insert(instance_id, updated.clone());
            Some(updated)
        };

        let after = result.as_ref().map(|u| item_event_snapshot(u, subj));
        self.engine.record_event(
            realm_id,
            tx_id,
            corr,
            None,
            Some(idempotency_key),
            Some(ctx.operator_id.to_string()),
            None,
            EventSource::GmCli,
            EventType::ItemBurned,
            Some(ctx.reason.clone()),
            before,
            after,
            vec![
                EntityRef::new(EntityType::Item, instance_id.to_string()),
                EntityRef::new(EntityType::Account, subj.to_string()),
            ],
            now,
        );
        self.engine
            .store_idempotency(realm_id, idempotency_key, req_hash, &result, now)?;
        Ok(result)
    }

    /// Grants currency into a specific bucket using a striped system mint source account.
    #[allow(clippy::too_many_arguments)]
    pub fn grant_currency(
        &mut self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        account_id: &AccountId,
        character_id: Option<CharacterId>,
        currency_id: &CurrencyId,
        bucket: CurrencyBucket,
        expires_at: Option<DateTime<Utc>>,
        amount: i64,
        idempotency_key: &IdempotencyKey,
    ) -> Result<CurrencyTransferResult> {
        let now = self.engine.clock.now();
        let corr = self.engine.new_correlation_id(now);
        let req_hash = canonical_request_hash(
            "admin_grant_currency",
            &json!({
                "realm_id": realm_id, "account_id": account_id, "character_id": &character_id,
                "currency_id": currency_id, "bucket": bucket, "expires_at": expires_at, "amount": amount
            }),
        )?;
        if let Some(cached) = self.engine.check_idempotency::<CurrencyTransferResult>(
            realm_id,
            idempotency_key,
            &req_hash,
        )? {
            return Ok(cached);
        }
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

        let subj = self.engine.ensure_subject(realm_id, account_id, now);
        let subj_str = subj.to_string();
        let subj_acct = AccountId::new(subj_str.clone())?;

        let routing_seed = self.engine.next_seq();
        let sink_key = system_sink_stripe(realm_id, "mint", currency_id, routing_seed);
        let system_owner = AccountId::new("system")?;
        self.engine.ensure_currency_account(
            sink_key.clone(),
            realm_id,
            &system_owner,
            None,
            currency_id,
            CurrencyBucket::Free,
            None,
            true,
        );

        let player_key = player_currency_account_key(
            realm_id,
            &subj_str,
            character_id.as_ref(),
            currency_id,
            bucket,
            expires_at,
        );
        self.engine.ensure_currency_account(
            player_key.clone(),
            realm_id,
            &subj_acct,
            character_id,
            currency_id,
            bucket,
            expires_at,
            false,
        );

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
            .apply_postings(realm_id, currency_id, &postings)?;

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
            EventType::CurrencyGranted,
            Some(ctx.reason.clone()),
            None,
            Some(json!({ "subject_id": subj, "currency_id": currency_id, "bucket": bucket, "amount": amount })),
            vec![EntityRef::new(EntityType::Account, subj_str)],
            now,
        );
        let res = CurrencyTransferResult { tx_id, postings };
        self.engine
            .store_idempotency(realm_id, idempotency_key, req_hash, &res, now)?;
        Ok(res)
    }

    /// Force-unlocks a custom-locked item (refuses open trade locks so trade escrow never breaks).
    pub fn force_unlock_item(
        &mut self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        instance_id: InstanceId,
    ) -> Result<ItemInstance> {
        let now = self.engine.clock.now();
        let item = self
            .engine
            .items
            .get(&instance_id)
            .filter(|i| &i.realm_id == realm_id)
            .cloned()
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "item".to_string(),
                entity_id: instance_id.to_string(),
            })?;
        if let Some(lock) = &item.lock
            && (lock.kind == LockKind::Trade || lock.kind == LockKind::Auction)
        {
            return Err(EconomyError::InvalidInput {
                field: "instance_id".to_string(),
                reason: "cannot force_unlock an item escrowed in an open trade or active auction; cancel it instead"
                    .to_string(),
            });
        }
        let subj = self.engine.ensure_subject(realm_id, &item.account_id, now);
        let mut updated = item;
        updated.lock = None;
        updated.version += 1;
        self.engine.items.insert(instance_id, updated.clone());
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
            EventSource::GmCli,
            EventType::ItemUnlocked,
            Some(ctx.reason.clone()),
            None,
            Some(item_event_snapshot(&updated, subj)),
            vec![
                EntityRef::new(EntityType::Item, instance_id.to_string()),
                EntityRef::new(EntityType::Account, subj.to_string()),
            ],
            now,
        );
        Ok(updated)
    }

    /// Sets or updates a live-patch template rule.
    pub fn set_template_rule(&mut self, ctx: &AdminContext, rule: TemplateRule) -> Result<()> {
        if rule.max_stack_size <= 0 {
            return Err(EconomyError::InvalidInput {
                field: "max_stack_size".to_string(),
                reason: "max_stack_size must be >= 1".to_string(),
            });
        }
        let now = self.engine.clock.now();
        let realm_id = rule.realm_id.clone();
        let template_id = rule.template_id.clone();
        if rule.frozen {
            self.engine
                .breakers
                .entry(realm_id.clone())
                .or_default()
                .frozen_templates
                .insert(template_id.clone());
        } else if let Some(b) = self.engine.breakers.get_mut(&realm_id) {
            b.frozen_templates.remove(&template_id);
        }
        self.engine
            .template_rules
            .insert((realm_id.clone(), template_id.clone()), rule.clone());
        let tx_id = self.engine.new_tx_id(now);
        let corr = self.engine.new_correlation_id(now);
        self.engine.record_event(
            &realm_id,
            tx_id,
            corr,
            None,
            None,
            Some(ctx.operator_id.to_string()),
            None,
            EventSource::GmCli,
            EventType::TemplateRuleUpdated,
            Some(ctx.reason.clone()),
            None,
            serde_json::to_value(&rule).ok(),
            vec![EntityRef::new(
                EntityType::Template,
                template_id.to_string(),
            )],
            now,
        );
        Ok(())
    }

    /// Pauses or unpauses all trading in `realm_id`.
    pub fn set_trading_paused(&mut self, ctx: &AdminContext, realm_id: &RealmId, paused: bool) {
        let now = self.engine.clock.now();
        let entry = self.engine.breakers.entry(realm_id.clone()).or_default();
        entry.trading_paused_reason = paused.then(|| ctx.reason.clone());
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
            EventSource::GmCli,
            EventType::CircuitBreakerUpdated,
            Some(ctx.reason.clone()),
            None,
            Some(json!({ "trading_paused": paused })),
            vec![EntityRef::new(
                EntityType::Account,
                ctx.operator_id.to_string(),
            )],
            now,
        );
    }

    /// Pauses or unpauses auctions in `realm_id`.
    pub fn set_auctions_paused(&mut self, ctx: &AdminContext, realm_id: &RealmId, paused: bool) {
        let now = self.engine.clock.now();
        let entry = self.engine.breakers.entry(realm_id.clone()).or_default();
        entry.auctions_paused_reason = paused.then(|| ctx.reason.clone());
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
            EventSource::GmCli,
            EventType::CircuitBreakerUpdated,
            Some(ctx.reason.clone()),
            None,
            Some(json!({ "auctions_paused": paused })),
            vec![EntityRef::new(
                EntityType::Account,
                ctx.operator_id.to_string(),
            )],
            now,
        );
    }

    /// Quarantines or unquarantines an account from outbound transfers/trades.
    pub fn set_account_quarantine(
        &mut self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        account_id: &AccountId,
        quarantined: bool,
    ) {
        let now = self.engine.clock.now();
        let subj = self.engine.ensure_subject(realm_id, account_id, now);
        let entry = self.engine.breakers.entry(realm_id.clone()).or_default();
        if quarantined {
            entry
                .quarantined_accounts
                .insert(account_id.clone(), ctx.reason.clone());
        } else {
            entry.quarantined_accounts.remove(account_id);
        }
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
            EventSource::GmCli,
            EventType::AccountQuarantined,
            Some(ctx.reason.clone()),
            None,
            Some(json!({ "subject_id": subj, "quarantined": quarantined })),
            vec![EntityRef::new(EntityType::Account, subj.to_string())],
            now,
        );
    }

    /// Scrubs external player PII in `subject_identities` without mutating append-only ledger rows.
    pub fn anonymize_subject(
        &mut self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        account_id: &AccountId,
    ) -> Result<SubjectIdentity> {
        let now = self.engine.clock.now();
        let sid = self
            .engine
            .subjects
            .remove(&(realm_id.clone(), account_id.clone()))
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "subject".to_string(),
                entity_id: account_id.to_string(),
            })?;
        let identity = self
            .engine
            .subject_identities
            .get_mut(&sid)
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "subject".to_string(),
                entity_id: sid.to_string(),
            })?;
        identity.external_account_id = None;
        identity.anonymized_at = Some(now);
        let cloned = identity.clone();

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
            EventSource::GmCli,
            EventType::SubjectAnonymized,
            Some(ctx.reason.clone()),
            None,
            Some(json!({ "subject_id": sid, "anonymized_at": now })),
            vec![EntityRef::new(EntityType::Account, sid.to_string())],
            now,
        );
        Ok(cloned)
    }
}

/// Background expiration and retention sweeper operations.
pub struct MemorySweeperOps<'a> {
    engine: &'a mut MemoryEngine,
}

impl MemorySweeperOps<'_> {
    /// Expires up to `batch_size` overdue open trades, releasing locks and refunding exact escrow legs.
    pub fn sweep_expired_trades(&mut self, batch_size: usize) -> Result<usize> {
        let now = self.engine.clock.now();
        let expired: Vec<TradeSession> = self
            .engine
            .trades
            .values()
            .filter(|t| t.status == TradeStatus::Open && t.expires_at <= now)
            .take(batch_size)
            .cloned()
            .collect();

        let count = expired.len();
        for trade in expired {
            let tx_id = self.engine.new_tx_id(now);
            let corr = self.engine.new_correlation_id(now);
            self.engine.release_trade_escrow_and_locks(
                &trade,
                TradeStatus::Expired,
                EventType::TradeExpired,
                EventSource::ExpirySweeper,
                None,
                tx_id,
                corr,
                None,
                now,
            )?;
        }
        Ok(count)
    }

    /// Clears expired non-trade custom locks and emits `ItemUnlocked` forensic events.
    pub fn sweep_expired_locks(&mut self) -> usize {
        let now = self.engine.clock.now();
        let expired: Vec<ItemInstance> = self
            .engine
            .items
            .values()
            .filter(|i| {
                i.lock.as_ref().is_some_and(|l| {
                    l.kind != LockKind::Trade && l.kind != LockKind::Auction && !l.is_active_at(now)
                })
            })
            .cloned()
            .collect();
        let cleared = expired.len();
        for item in expired {
            let subj = self
                .engine
                .ensure_subject(&item.realm_id, &item.account_id, now);
            let before = item.lock.clone();
            if let Some(stored) = self.engine.items.get_mut(&item.instance_id) {
                stored.lock = None;
                stored.version += 1;
            }
            let tx_id = self.engine.new_tx_id(now);
            let corr = self.engine.new_correlation_id(now);
            self.engine.record_event(
                &item.realm_id,
                tx_id,
                corr,
                None,
                None,
                None,
                None,
                EventSource::ExpirySweeper,
                EventType::ItemUnlocked,
                Some("lock_expired".to_string()),
                Some(json!({ "lock": before })),
                Some(json!({ "lock": null })),
                vec![
                    EntityRef::new(EntityType::Item, item.instance_id.to_string()),
                    EntityRef::new(EntityType::Account, subj.to_string()),
                ],
                now,
            );
        }
        cleared
    }

    /// Prunes expired idempotency records.
    pub fn prune_idempotency_keys(&mut self) -> usize {
        let now = self.engine.clock.now();
        let before = self.engine.idempotency.len();
        self.engine.idempotency.retain(|_, v| v.expires_at > now);
        before - self.engine.idempotency.len()
    }
}

/// Realm-scoped forensic timeline query handle (`debug_trade`, `trace_item`, `debug_player`).
pub struct MemoryDebugOps<'a> {
    engine: &'a MemoryEngine,
}

impl MemoryDebugOps<'_> {
    /// Full chronological timeline of a P2P trade interleaving committed events & rejected attempts.
    pub fn debug_trade(
        &self,
        realm_id: &RealmId,
        trade_id: TradeId,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<CursorPage<TimelineEntry>> {
        self.timeline_for(
            realm_id,
            EntityType::Trade,
            &trade_id.to_string(),
            None,
            None,
            cursor,
            limit,
        )
    }

    /// Full lineage timeline of an item instance across mint, splits, merges, locks, and trades.
    pub fn trace_item(
        &self,
        realm_id: &RealmId,
        instance_id: InstanceId,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<CursorPage<TimelineEntry>> {
        self.timeline_for(
            realm_id,
            EntityType::Item,
            &instance_id.to_string(),
            None,
            None,
            cursor,
            limit,
        )
    }

    /// Unified timeline of an account (or opaque `SubjectId` string) in `realm_id` within `[from, to]`.
    pub fn debug_player(
        &self,
        realm_id: &RealmId,
        account_id: &AccountId,
        from: Option<DateTime<Utc>>,
        to: Option<DateTime<Utc>>,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<CursorPage<TimelineEntry>> {
        let lookup = self
            .engine
            .subjects
            .get(&(realm_id.clone(), account_id.clone()))
            .map_or_else(|| account_id.to_string(), SubjectId::to_string);
        self.timeline_for(
            realm_id,
            EntityType::Account,
            &lookup,
            from,
            to,
            cursor,
            limit,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn timeline_for(
        &self,
        realm_id: &RealmId,
        entity_type: EntityType,
        entity_id: &str,
        from: Option<DateTime<Utc>>,
        to: Option<DateTime<Utc>>,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<CursorPage<TimelineEntry>> {
        let parsed_cursor = match cursor {
            Some(c) => {
                let (ts_str, id_str) =
                    c.split_once('|')
                        .ok_or_else(|| EconomyError::InvalidInput {
                            field: "cursor".to_string(),
                            reason: "cursor must be `<rfc3339>|<uuid>`".to_string(),
                        })?;
                let ts = DateTime::parse_from_rfc3339(ts_str)
                    .map_err(|e| EconomyError::InvalidInput {
                        field: "cursor".to_string(),
                        reason: format!("invalid cursor timestamp: {e}"),
                    })?
                    .with_timezone(&Utc);
                Some((ts, EventId::from_str(id_str)?))
            }
            None => None,
        };

        let mut entries = Vec::new();
        for ev in &self.engine.events {
            if &ev.realm_id != realm_id {
                continue;
            }
            if from.is_some_and(|f| ev.occurred_at < f) || to.is_some_and(|t| ev.occurred_at > t) {
                continue;
            }
            if parsed_cursor.is_some_and(|(ct, cid)| (ev.occurred_at, ev.event_id) <= (ct, cid)) {
                continue;
            }
            if ev
                .entity_refs
                .iter()
                .any(|r| r.entity_type == entity_type && r.entity_id == entity_id)
            {
                entries.push(TimelineEntry::Committed(ev.clone()));
            }
        }
        for rej in &self.engine.rejected_attempts {
            if &rej.realm_id != realm_id {
                continue;
            }
            if from.is_some_and(|f| rej.occurred_at < f) || to.is_some_and(|t| rej.occurred_at > t)
            {
                continue;
            }
            if parsed_cursor.is_some_and(|(ct, cid)| (rej.occurred_at, rej.attempt_id) <= (ct, cid))
            {
                continue;
            }
            let matches_entity =
                rej.entity_type == Some(entity_type) && rej.entity_id.as_deref() == Some(entity_id);
            let matches_actor = entity_type == EntityType::Account
                && rej.actor_account_id.as_ref().map(AccountId::as_str) == Some(entity_id);
            if matches_entity || matches_actor {
                entries.push(TimelineEntry::Rejected(rej.clone()));
            }
        }
        entries.sort_by_key(|e| (e.occurred_at(), e.entry_id()));
        let has_more = entries.len() > limit;
        entries.truncate(limit);
        let next_cursor = if has_more {
            entries
                .last()
                .map(|last| format!("{}|{}", last.occurred_at().to_rfc3339(), last.entry_id()))
        } else {
            None
        };
        Ok(CursorPage {
            items: entries,
            next_cursor,
        })
    }
}

#[path = "memory_phase2.rs"]
mod phase2;
