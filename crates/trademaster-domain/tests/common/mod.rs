//! Shared fixtures for the behaviour tests of the in-memory reference engine.

#![allow(clippy::unwrap_used, clippy::expect_used, dead_code)]

use chrono::{DateTime, Duration, Utc};
use serde_json::{Value, json};
use std::sync::Arc;
use trademaster_domain::memory::{MemoryConfig, MemoryEngine};
use trademaster_domain::{
    AccountId, AdminContext, AuctionListing, BindingPolicy, CharacterId, Clock, ContainerId,
    CurrencyBucket, CurrencyId, EconomyError, EventType, IdempotencyKey, InstanceId, OperatorId,
    PostAuctionRequest, RealmId, SpendPriority, TemplateId, TxId, VirtualClock,
};

pub fn t0() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-06-01T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc)
}
pub fn realm() -> RealmId {
    RealmId::new("eu").unwrap()
}
pub fn acct(s: &str) -> AccountId {
    AccountId::new(s).unwrap()
}
pub fn ch(s: &str) -> CharacterId {
    CharacterId::new(s).unwrap()
}
pub fn cur(s: &str) -> CurrencyId {
    CurrencyId::new(s).unwrap()
}
pub fn gold() -> CurrencyId {
    cur("gold")
}
pub fn bag() -> ContainerId {
    ContainerId::new("backpack").unwrap()
}
pub fn tpl(s: &str) -> TemplateId {
    TemplateId::new(s).unwrap()
}
pub fn gm() -> AdminContext {
    AdminContext::new(OperatorId::new("gm").unwrap(), "test").unwrap()
}
pub fn key(s: impl Into<String>) -> IdempotencyKey {
    IdempotencyKey::new(s).unwrap()
}

/// Engine plus a counter handing out fresh idempotency keys.
pub struct World {
    pub clock: Arc<VirtualClock>,
    pub engine: MemoryEngine,
    next: u64,
}

impl World {
    pub fn new() -> Self {
        Self::with_config(MemoryConfig::default())
    }

    pub fn with_config(config: MemoryConfig) -> Self {
        let clock = Arc::new(VirtualClock::new(t0()));
        Self {
            engine: MemoryEngine::new(clock.clone(), config),
            clock,
            next: 0,
        }
    }

    pub fn k(&mut self) -> IdempotencyKey {
        self.next += 1;
        key(format!("k{}", self.next))
    }

    pub fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }

    pub fn grant(&mut self, who: &str, amount: i64) -> TxId {
        self.grant_in(who, CurrencyBucket::Free, None, amount)
    }

    pub fn grant_in(
        &mut self,
        who: &str,
        bucket: CurrencyBucket,
        expires_at: Option<DateTime<Utc>>,
        amount: i64,
    ) -> TxId {
        let k = self.k();
        self.engine
            .admin()
            .grant_currency(
                &gm(),
                &realm(),
                &acct(who),
                None,
                &gold(),
                bucket,
                expires_at,
                amount,
                &k,
            )
            .unwrap()
            .tx_id
    }

    pub fn mint(&mut self, who: &str, template: &str, quantity: i64) -> InstanceId {
        self.mint_with(
            who,
            None,
            template,
            quantity,
            BindingPolicy::Unbound,
            json!({}),
        )
    }

    pub fn mint_with(
        &mut self,
        who: &str,
        character: Option<&str>,
        template: &str,
        quantity: i64,
        binding: BindingPolicy,
        metadata: Value,
    ) -> InstanceId {
        let k = self.k();
        self.engine
            .admin()
            .mint_item(
                &gm(),
                &realm(),
                tpl(template),
                acct(who),
                character.map(ch),
                bag(),
                quantity,
                binding,
                metadata,
                &k,
            )
            .unwrap()
            .instance_id
    }

    pub fn balance(&self, who: &str) -> i64 {
        self.engine
            .spendable_balance(&realm(), &acct(who), None, &gold())
    }

    pub fn transfer(&mut self, from: &str, to: &str, amount: i64) -> Result<TxId, EconomyError> {
        let k = self.k();
        self.engine
            .player()
            .transfer_currency(
                &realm(),
                &acct(from),
                None,
                &acct(to),
                None,
                &gold(),
                amount,
                SpendPriority::default(),
                &k,
            )
            .map(|r| r.tx_id)
    }

    pub fn auction_request(
        &self,
        seller: &str,
        item: InstanceId,
        starting_bid: i64,
        buyout: Option<i64>,
    ) -> PostAuctionRequest {
        PostAuctionRequest {
            realm_id: realm(),
            seller_account_id: acct(seller),
            seller_character_id: None,
            instance_id: item,
            valuation_bucket: None,
            currency_id: gold(),
            starting_bid,
            min_increment: 1,
            buyout_price: buyout,
            listing_deposit: 0,
            deposit_spend_priority: SpendPriority::default(),
            tax_bps: 0,
            extend_on_late_bid_secs: 0,
            expires_at: self.now() + Duration::hours(1),
        }
    }

    pub fn post(&mut self, request: &PostAuctionRequest) -> Result<AuctionListing, EconomyError> {
        let k = self.k();
        self.engine.player().create_auction(request, &k)
    }

    pub fn last_tx(&self, event_type: EventType) -> TxId {
        self.engine
            .events()
            .iter()
            .rev()
            .find(|e| e.event_type == event_type)
            .unwrap()
            .tx_id
    }

    pub fn assert_ok(&self) {
        let report = self.engine.verify_invariants();
        assert!(report.is_ok(), "{:?}", report.violations);
    }
}

/// Asserts `result` failed with `InvalidInput` on `field`.
#[track_caller]
pub fn assert_invalid<T: std::fmt::Debug>(result: Result<T, EconomyError>, field: &str) {
    match result {
        Err(EconomyError::InvalidInput { field: f, .. }) => assert_eq!(f, field),
        other => panic!("expected InvalidInput({field}), got {other:?}"),
    }
}
