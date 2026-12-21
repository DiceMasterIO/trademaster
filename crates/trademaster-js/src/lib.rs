//! Node.js / Bun (`NAPI-RS` v3) native bindings for Trademaster.
//!
//! Exposes:
//! - [`MemoryEngine`] — synchronous deterministic reference engine with `VirtualClock`
//! - [`PgEconomy`] — async Tokio-backed PostgreSQL economy engine returning native JS `Promise`s
//! - [`RiskEngine`] — async anti-RMT outbox consumer & baseline evaluator
//!
//! Every [`EconomyError`] is surfaced with a stable `[<ErrorCode>] <message>` prefix so callers
//! can branch deterministically on machine-readable codes.

use chrono::{DateTime, Duration, Utc};
use napi::{Error, Result, Status};
use napi_derive::napi;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::str::FromStr;
use std::sync::Arc;
use trademaster_domain::memory::{MemoryConfig, MemoryEngine as RustMemoryEngine};
use trademaster_domain::{
    AccountId, AdminContext, AuctionSearchFilter, BindingPolicy, CharacterId, Clock, ContainerId,
    CraftRequest, CurrencyBucket, CurrencyId, EconomyError, FlagId, IdempotencyKey, InstanceId,
    ListingId, LockKind, LockRef, MetadataPatch, OperatorId, PostAuctionRequest,
    PreparedAuctionBuyoutToken, PreparedCraftToken, PreparedTradeCommitToken,
    PreparedTransferToken, ProviderTxId, RealmId, RollbackMode, SpendPriority, TemplateId,
    TemplateRule, TradeId, TxId, VirtualClock,
};
use trademaster_pg::{PgConfig, PgEconomy as RustPgEconomy};
use trademaster_risk::{ContextTags, RiskConfig, RiskEngine as RustRiskEngine, RiskFlagStatus};

fn map_err(err: EconomyError) -> Error {
    Error::new(Status::GenericFailure, format!("[{}] {}", err.code(), err))
}

fn invalid(msg: impl Into<String>) -> Error {
    Error::new(Status::InvalidArg, format!("[InvalidInput] {}", msg.into()))
}

fn to_val<T: Serialize>(v: &T) -> Result<Value> {
    serde_json::to_value(v).map_err(|e| invalid(format!("serialization failed: {e}")))
}

fn from_val<T: DeserializeOwned>(v: Value, label: &str) -> Result<T> {
    serde_json::from_value(v).map_err(|e| invalid(format!("invalid {label}: {e}")))
}

fn parse_dt(raw: &str, field: &str) -> Result<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw)
        .map(|d| d.with_timezone(&Utc))
        .map_err(|e| invalid(format!("invalid RFC3339 `{field}`: {e}")))
}

fn parse_opt_dt(raw: Option<String>, field: &str) -> Result<Option<DateTime<Utc>>> {
    raw.as_deref().map(|s| parse_dt(s, field)).transpose()
}

fn parse_realm(s: &str) -> Result<RealmId> {
    RealmId::new(s).map_err(map_err)
}
fn parse_account(s: &str) -> Result<AccountId> {
    AccountId::new(s).map_err(map_err)
}
fn parse_opt_char(s: Option<String>) -> Result<Option<CharacterId>> {
    s.map(|v| CharacterId::new(v).map_err(map_err)).transpose()
}
fn parse_currency(s: &str) -> Result<CurrencyId> {
    CurrencyId::new(s).map_err(map_err)
}
fn parse_template(s: &str) -> Result<TemplateId> {
    TemplateId::new(s).map_err(map_err)
}
fn parse_container(s: &str) -> Result<ContainerId> {
    ContainerId::new(s).map_err(map_err)
}
fn parse_idem(s: &str) -> Result<IdempotencyKey> {
    IdempotencyKey::new(s).map_err(map_err)
}
fn parse_lock_ref(s: &str) -> Result<LockRef> {
    LockRef::new(s).map_err(map_err)
}
fn parse_provider_tx(s: &str) -> Result<ProviderTxId> {
    ProviderTxId::new(s).map_err(map_err)
}
fn parse_instance(s: &str) -> Result<InstanceId> {
    InstanceId::from_str(s).map_err(map_err)
}
fn parse_trade(s: &str) -> Result<TradeId> {
    TradeId::from_str(s).map_err(map_err)
}
fn parse_listing(s: &str) -> Result<ListingId> {
    ListingId::from_str(s).map_err(map_err)
}
fn parse_tx(s: &str) -> Result<TxId> {
    TxId::from_str(s).map_err(map_err)
}
fn parse_flag(s: &str) -> Result<FlagId> {
    FlagId::from_str(s).map_err(map_err)
}
fn parse_admin(operator_id: &str, reason: &str) -> Result<AdminContext> {
    let op = OperatorId::new(operator_id).map_err(map_err)?;
    AdminContext::new(op, reason).map_err(map_err)
}
fn parse_bucket(s: Option<String>, default: &str) -> Result<CurrencyBucket> {
    CurrencyBucket::from_str(s.as_deref().unwrap_or(default)).map_err(map_err)
}
fn parse_binding(s: Option<String>) -> Result<BindingPolicy> {
    BindingPolicy::from_str(s.as_deref().unwrap_or("unbound")).map_err(map_err)
}
fn parse_lock_kind(s: &str) -> Result<LockKind> {
    LockKind::parse_db_str(s).map_err(map_err)
}
fn parse_priority(s: Option<String>) -> Result<SpendPriority> {
    match s.as_deref().unwrap_or("soonest_expiring_first") {
        "soonest_expiring_first" => Ok(SpendPriority::SoonestExpiringFirst),
        "free_before_paid" => Ok(SpendPriority::FreeBeforePaid),
        "paid_before_free" => Ok(SpendPriority::PaidBeforeFree),
        other => Err(invalid(format!("unknown spend priority `{other}`"))),
    }
}
fn parse_patch(mode: Option<String>, val: Value) -> Result<MetadataPatch> {
    match mode.as_deref().unwrap_or("merge_patch") {
        "merge_patch" => Ok(MetadataPatch::MergePatch(val)),
        "replace" => Ok(MetadataPatch::Replace(val)),
        other => Err(invalid(format!("unknown metadata patch mode `{other}`"))),
    }
}
fn parse_rollback_mode(s: &str) -> Result<RollbackMode> {
    RollbackMode::from_str(s).map_err(map_err)
}
fn parse_risk_status(s: &str) -> Result<RiskFlagStatus> {
    RiskFlagStatus::from_str(s).map_err(map_err)
}

/// Returns the crate version of the native Trademaster addon.
#[napi]
pub fn version() -> String {
    env!("CARGO_PKG_VERSION").to_string()
}

/// Pure Sans-I/O in-memory reference economy engine with deterministic `VirtualClock`.
#[napi]
pub struct MemoryEngine {
    clock: Arc<VirtualClock>,
    inner: RustMemoryEngine,
}

#[napi]
impl MemoryEngine {
    /// Creates a new in-memory economy engine anchored at `start_time` (RFC3339 UTC).
    #[napi(constructor)]
    pub fn new(
        start_time: Option<String>,
        max_open_trades_per_account: Option<i64>,
        max_active_listings_per_account: Option<i64>,
        prepared_token_ttl_secs: Option<i64>,
    ) -> Result<Self> {
        let start = match start_time.as_deref() {
            Some(ts) => parse_dt(ts, "startTime")?,
            None => Utc::now(),
        };
        let clock = Arc::new(VirtualClock::new(start));
        let defaults = MemoryConfig::default();
        let cfg = MemoryConfig {
            max_open_trades_per_character: max_open_trades_per_account
                .unwrap_or(defaults.max_open_trades_per_character),
            max_active_listings_per_account: max_active_listings_per_account
                .unwrap_or(defaults.max_active_listings_per_account),
            prepared_token_ttl: Duration::seconds(prepared_token_ttl_secs.unwrap_or(30)),
            ..defaults
        };
        let dyn_clock: Arc<dyn Clock> = clock.clone();
        Ok(Self {
            clock,
            inner: RustMemoryEngine::new(dyn_clock, cfg),
        })
    }

    /// Advances the deterministic `VirtualClock` by `seconds`.
    #[napi]
    pub fn advance_time_secs(&self, seconds: i64) -> String {
        self.clock.advance(Duration::seconds(seconds));
        self.clock.now().to_rfc3339()
    }

    /// Returns the current virtual clock timestamp in RFC3339 UTC format.
    #[napi]
    pub fn now_iso(&self) -> String {
        self.clock.now().to_rfc3339()
    }

    /// Returns a deterministic SHA-256 fingerprint of the entire economy state.
    #[napi]
    pub fn state_fingerprint(&self) -> Result<String> {
        self.inner.state_fingerprint().map_err(map_err)
    }

    /// Runs global conservation-of-mass, lock bijection, and escrow invariant checks.
    #[napi]
    pub fn verify_invariants(&self) -> Result<Value> {
        to_val(&self.inner.verify_invariants())
    }

    /// Returns total non-expired spendable currency balance for an account/character.
    #[napi]
    pub fn spendable_balance(
        &self,
        realm_id: String,
        account_id: String,
        currency_id: String,
        character_id: Option<String>,
    ) -> Result<i64> {
        let realm = parse_realm(&realm_id)?;
        let acc = parse_account(&account_id)?;
        let ch = parse_opt_char(character_id)?;
        let cur = parse_currency(&currency_id)?;
        Ok(self
            .inner
            .spendable_balance(&realm, &acc, ch.as_ref(), &cur))
    }

    /// Reads an item instance by UUID, returning `null` if absent.
    #[napi]
    pub fn get_item(&self, realm_id: String, instance_id: String) -> Result<Option<Value>> {
        let realm = parse_realm(&realm_id)?;
        let iid = parse_instance(&instance_id)?;
        self.inner
            .items()
            .get(&iid)
            .filter(|i| i.realm_id == realm)
            .map(to_val)
            .transpose()
    }

    /// Reads an auction listing by UUID, returning `null` if absent.
    #[napi]
    pub fn get_auction(&self, realm_id: String, listing_id: String) -> Result<Option<Value>> {
        let realm = parse_realm(&realm_id)?;
        let lid = parse_listing(&listing_id)?;
        self.inner
            .auctions()
            .get(&lid)
            .filter(|l| l.realm_id == realm)
            .map(to_val)
            .transpose()
    }

    /// Audited admin grant of currency into `paid`, `free`, or `promo_expiring` buckets.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub fn grant_currency(
        &mut self,
        operator_id: String,
        reason: String,
        realm_id: String,
        account_id: String,
        currency_id: String,
        amount: i64,
        idempotency_key: String,
        bucket: Option<String>,
        character_id: Option<String>,
        expires_at: Option<String>,
    ) -> Result<Value> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let acc = parse_account(&account_id)?;
        let ch = parse_opt_char(character_id)?;
        let cur = parse_currency(&currency_id)?;
        let b = parse_bucket(bucket, "free")?;
        let exp = parse_opt_dt(expires_at, "expiresAt")?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .admin()
            .grant_currency(&ctx, &realm, &acc, ch, &cur, b, exp, amount, &idem)
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Audited admin IAP currency grant linked to an external `providerTxId`.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub fn grant_currency_with_provider(
        &mut self,
        operator_id: String,
        reason: String,
        realm_id: String,
        provider_tx_id: String,
        account_id: String,
        currency_id: String,
        amount: i64,
        idempotency_key: String,
        bucket: Option<String>,
        character_id: Option<String>,
        expires_at: Option<String>,
    ) -> Result<Value> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let ptx = parse_provider_tx(&provider_tx_id)?;
        let acc = parse_account(&account_id)?;
        let ch = parse_opt_char(character_id)?;
        let cur = parse_currency(&currency_id)?;
        let b = parse_bucket(bucket, "paid")?;
        let exp = parse_opt_dt(expires_at, "expiresAt")?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .admin()
            .grant_currency_with_provider(&ctx, &realm, ptx, &acc, ch, &cur, b, exp, amount, &idem)
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Transfers currency between accounts preserving paid/free/promo bucket provenance.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub fn transfer_currency(
        &mut self,
        realm_id: String,
        from_account: String,
        to_account: String,
        currency_id: String,
        amount: i64,
        idempotency_key: String,
        priority: Option<String>,
        from_character: Option<String>,
        to_character: Option<String>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let from_acc = parse_account(&from_account)?;
        let to_acc = parse_account(&to_account)?;
        let from_ch = parse_opt_char(from_character)?;
        let to_ch = parse_opt_char(to_character)?;
        let cur = parse_currency(&currency_id)?;
        let prio = parse_priority(priority)?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .transfer_currency(
                &realm, &from_acc, from_ch, &to_acc, to_ch, &cur, amount, prio, &idem,
            )
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Audited admin minting of a new item instance.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub fn mint_item(
        &mut self,
        operator_id: String,
        reason: String,
        realm_id: String,
        template_id: String,
        account_id: String,
        container_id: String,
        quantity: i64,
        idempotency_key: String,
        binding_policy: Option<String>,
        metadata: Option<Value>,
        character_id: Option<String>,
    ) -> Result<Value> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let tpl = parse_template(&template_id)?;
        let acc = parse_account(&account_id)?;
        let ch = parse_opt_char(character_id)?;
        let cont = parse_container(&container_id)?;
        let bind = parse_binding(binding_policy)?;
        let meta = metadata.unwrap_or_else(|| json!({}));
        let idem = parse_idem(&idempotency_key)?;
        let item = self
            .inner
            .admin()
            .mint_item(
                &ctx, &realm, tpl, acc, ch, cont, quantity, bind, meta, &idem,
            )
            .map_err(map_err)?;
        to_val(&item)
    }

    /// Audited admin burn of `quantity` units from an item stack.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub fn burn_item(
        &mut self,
        operator_id: String,
        reason: String,
        realm_id: String,
        instance_id: String,
        quantity: i64,
        idempotency_key: String,
    ) -> Result<Option<Value>> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let iid = parse_instance(&instance_id)?;
        let idem = parse_idem(&idempotency_key)?;
        let rem = self
            .inner
            .admin()
            .burn_item(&ctx, &realm, iid, quantity, &idem)
            .map_err(map_err)?;
        rem.as_ref().map(to_val).transpose()
    }

    /// Transfers an item instance between accounts/characters/containers.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub fn transfer_item(
        &mut self,
        realm_id: String,
        actor_account: String,
        instance_id: String,
        to_account: String,
        to_container: String,
        idempotency_key: String,
        to_character: Option<String>,
        expected_version: Option<i64>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let iid = parse_instance(&instance_id)?;
        let to_acc = parse_account(&to_account)?;
        let to_ch = parse_opt_char(to_character)?;
        let to_cont = parse_container(&to_container)?;
        let idem = parse_idem(&idempotency_key)?;
        let item = self
            .inner
            .player()
            .transfer_item(
                &realm,
                &actor,
                iid,
                &to_acc,
                to_ch,
                to_cont,
                expected_version,
                &idem,
            )
            .map_err(map_err)?;
        to_val(&item)
    }

    /// Lock-free Prepare step returning a TOCTOU-safe `PreparedTransferToken`.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub fn prepare_transfer_item(
        &mut self,
        realm_id: String,
        actor_account: String,
        instance_id: String,
        to_account: String,
        to_container: String,
        to_character: Option<String>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let iid = parse_instance(&instance_id)?;
        let to_acc = parse_account(&to_account)?;
        let to_ch = parse_opt_char(to_character)?;
        let to_cont = parse_container(&to_container)?;
        let tok = self
            .inner
            .player()
            .prepare_transfer_item(&realm, &actor, iid, &to_acc, to_ch, to_cont)
            .map_err(map_err)?;
        to_val(&tok)
    }

    /// Commits a previously prepared transfer token, re-verifying all TOCTOU preconditions.
    #[napi]
    pub fn commit_prepared_transfer(
        &mut self,
        token: Value,
        idempotency_key: String,
    ) -> Result<Value> {
        let tok: PreparedTransferToken = from_val(token, "PreparedTransferToken")?;
        let idem = parse_idem(&idempotency_key)?;
        let item = self
            .inner
            .player()
            .commit_prepared_transfer(&tok, &idem)
            .map_err(map_err)?;
        to_val(&item)
    }

    /// Splits `splitQty` units out of an existing stack into a new child instance.
    #[napi]
    pub fn split_item(
        &mut self,
        realm_id: String,
        actor_account: String,
        instance_id: String,
        split_qty: i64,
        idempotency_key: String,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let iid = parse_instance(&instance_id)?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .split_item(&realm, &actor, iid, split_qty, &idem)
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Merges `sourceId` into `targetId` when template, owner, binding, and metadata match.
    #[napi]
    pub fn merge_items(
        &mut self,
        realm_id: String,
        actor_account: String,
        source_id: String,
        target_id: String,
        idempotency_key: String,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let src = parse_instance(&source_id)?;
        let dst = parse_instance(&target_id)?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .merge_items(&realm, &actor, src, dst, &idem)
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Updates JSONB item metadata with optimistic version check and optional partial stack split.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub fn update_metadata(
        &mut self,
        realm_id: String,
        actor_account: String,
        instance_id: String,
        expected_version: i64,
        patch_value: Value,
        idempotency_key: String,
        mode: Option<String>,
        affect_quantity: Option<i64>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let iid = parse_instance(&instance_id)?;
        let patch = parse_patch(mode, patch_value)?;
        let idem = parse_idem(&idempotency_key)?;
        let item = self
            .inner
            .player()
            .update_metadata(
                &realm,
                &actor,
                iid,
                expected_version,
                affect_quantity,
                patch,
                &idem,
            )
            .map_err(map_err)?;
        to_val(&item)
    }

    /// Places a custom expiring lock (`mail`, `guild_bank`, or `custom:<tag>`) on an item.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub fn lock_item(
        &mut self,
        realm_id: String,
        actor_account: String,
        instance_id: String,
        lock_kind: String,
        lock_ref: String,
        idempotency_key: String,
        expires_at: Option<String>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let iid = parse_instance(&instance_id)?;
        let kind = parse_lock_kind(&lock_kind)?;
        let lref = parse_lock_ref(&lock_ref)?;
        let exp = parse_opt_dt(expires_at, "expiresAt")?;
        let idem = parse_idem(&idempotency_key)?;
        let item = self
            .inner
            .player()
            .lock_item(&realm, &actor, iid, kind, lref, exp, &idem)
            .map_err(map_err)?;
        to_val(&item)
    }

    /// Releases a non-trade/non-auction lock when `lockRef` matches.
    #[napi]
    pub fn unlock_item(
        &mut self,
        realm_id: String,
        actor_account: String,
        instance_id: String,
        lock_ref: String,
        idempotency_key: String,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let iid = parse_instance(&instance_id)?;
        let lref = parse_lock_ref(&lock_ref)?;
        let idem = parse_idem(&idempotency_key)?;
        let item = self
            .inner
            .player()
            .unlock_item(&realm, &actor, iid, &lref, &idem)
            .map_err(map_err)?;
        to_val(&item)
    }

    /// Force-unlocks a custom-locked item (refuses active trade/auction locks).
    #[napi]
    pub fn force_unlock_item(
        &mut self,
        operator_id: String,
        reason: String,
        realm_id: String,
        instance_id: String,
    ) -> Result<Value> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let iid = parse_instance(&instance_id)?;
        let item = self
            .inner
            .admin()
            .force_unlock_item(&ctx, &realm, iid)
            .map_err(map_err)?;
        to_val(&item)
    }

    /// Opens an escrow-backed P2P trade session between two players.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub fn open_trade(
        &mut self,
        realm_id: String,
        initiator_account: String,
        counterparty_account: String,
        ttl_secs: i64,
        idempotency_key: String,
        initiator_character: Option<String>,
        counterparty_character: Option<String>,
        initiator_receive_container: Option<String>,
        counterparty_receive_container: Option<String>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let init_acc = parse_account(&initiator_account)?;
        let cp_acc = parse_account(&counterparty_account)?;
        let init_ch = parse_opt_char(initiator_character)?;
        let cp_ch = parse_opt_char(counterparty_character)?;
        let idem = parse_idem(&idempotency_key)?;
        let ttl = Duration::seconds(ttl_secs);
        let trade =
            if initiator_receive_container.is_some() || counterparty_receive_container.is_some() {
                let init_recv =
                    parse_container(initiator_receive_container.as_deref().unwrap_or("backpack"))?;
                let cp_recv = parse_container(
                    counterparty_receive_container
                        .as_deref()
                        .unwrap_or("backpack"),
                )?;
                self.inner
                    .player()
                    .open_trade_with_containers(
                        &realm, &init_acc, init_ch, init_recv, &cp_acc, cp_ch, cp_recv, ttl, &idem,
                    )
                    .map_err(map_err)?
            } else {
                self.inner
                    .player()
                    .open_trade(&realm, &init_acc, init_ch, &cp_acc, cp_ch, ttl, &idem)
                    .map_err(map_err)?
            };
        to_val(&trade)
    }

    /// Escrows an item into an open P2P trade.
    #[napi]
    pub fn add_trade_item(
        &mut self,
        realm_id: String,
        actor_account: String,
        trade_id: String,
        instance_id: String,
        idempotency_key: String,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let tid = parse_trade(&trade_id)?;
        let iid = parse_instance(&instance_id)?;
        let idem = parse_idem(&idempotency_key)?;
        let trade = self
            .inner
            .player()
            .add_trade_item(&realm, &actor, tid, iid, &idem)
            .map_err(map_err)?;
        to_val(&trade)
    }

    /// Removes an offered item from an open P2P trade.
    #[napi]
    pub fn remove_trade_item(
        &mut self,
        realm_id: String,
        actor_account: String,
        trade_id: String,
        instance_id: String,
        idempotency_key: String,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let tid = parse_trade(&trade_id)?;
        let iid = parse_instance(&instance_id)?;
        let idem = parse_idem(&idempotency_key)?;
        let trade = self
            .inner
            .player()
            .remove_trade_item(&realm, &actor, tid, iid, &idem)
            .map_err(map_err)?;
        to_val(&trade)
    }

    /// Sets escrowed currency offered by `actorAccount` in a P2P trade.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub fn set_trade_currency(
        &mut self,
        realm_id: String,
        actor_account: String,
        trade_id: String,
        currency_id: String,
        amount: i64,
        idempotency_key: String,
        priority: Option<String>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let tid = parse_trade(&trade_id)?;
        let cur = parse_currency(&currency_id)?;
        let prio = parse_priority(priority)?;
        let idem = parse_idem(&idempotency_key)?;
        let trade = self
            .inner
            .player()
            .set_trade_currency(&realm, &actor, tid, &cur, amount, prio, &idem)
            .map_err(map_err)?;
        to_val(&trade)
    }

    /// Confirms a trade at `expectedRevision`.
    #[napi]
    pub fn confirm_trade(
        &mut self,
        realm_id: String,
        actor_account: String,
        trade_id: String,
        expected_revision: i64,
        idempotency_key: String,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let tid = parse_trade(&trade_id)?;
        let idem = parse_idem(&idempotency_key)?;
        let trade = self
            .inner
            .player()
            .confirm_trade(&realm, &actor, tid, expected_revision, &idem)
            .map_err(map_err)?;
        to_val(&trade)
    }

    /// Atomically commits a mutually confirmed P2P trade at `expectedRevision`.
    #[napi]
    pub fn commit_trade(
        &mut self,
        realm_id: String,
        actor_account: String,
        trade_id: String,
        expected_revision: i64,
        idempotency_key: String,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let tid = parse_trade(&trade_id)?;
        let idem = parse_idem(&idempotency_key)?;
        let trade = self
            .inner
            .player()
            .commit_trade(&realm, &actor, tid, expected_revision, &idem)
            .map_err(map_err)?;
        to_val(&trade)
    }

    /// Lock-free Prepare step returning a TOCTOU-safe `PreparedTradeCommitToken`.
    #[napi]
    pub fn prepare_trade_commit(
        &mut self,
        realm_id: String,
        trade_id: String,
        expected_revision: i64,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let tid = parse_trade(&trade_id)?;
        let tok = self
            .inner
            .player()
            .prepare_trade_commit(&realm, tid, expected_revision)
            .map_err(map_err)?;
        to_val(&tok)
    }

    /// Commits a previously prepared trade token.
    #[napi]
    pub fn commit_prepared_trade(
        &mut self,
        actor_account: String,
        token: Value,
        idempotency_key: String,
    ) -> Result<Value> {
        let actor = parse_account(&actor_account)?;
        let tok: PreparedTradeCommitToken = from_val(token, "PreparedTradeCommitToken")?;
        let idem = parse_idem(&idempotency_key)?;
        let trade = self
            .inner
            .player()
            .commit_prepared_trade(&actor, &tok, &idem)
            .map_err(map_err)?;
        to_val(&trade)
    }

    /// Cancels an open P2P trade.
    #[napi]
    pub fn cancel_trade(
        &mut self,
        realm_id: String,
        actor_account: String,
        trade_id: String,
        idempotency_key: String,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let tid = parse_trade(&trade_id)?;
        let idem = parse_idem(&idempotency_key)?;
        let trade = self
            .inner
            .player()
            .cancel_trade(&realm, &actor, tid, &idem)
            .map_err(map_err)?;
        to_val(&trade)
    }

    /// Atomically executes a multi-stack crafting recipe with catalysts and currency fees.
    #[napi]
    pub fn craft(&mut self, request: Value, idempotency_key: String) -> Result<Value> {
        let req: CraftRequest = from_val(request, "CraftRequest")?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self.inner.player().craft(&req, &idem).map_err(map_err)?;
        to_val(&res)
    }

    /// Lock-free Prepare step returning a TOCTOU-safe `PreparedCraftToken`.
    #[napi]
    pub fn prepare_craft(&mut self, request: Value) -> Result<Value> {
        let req: CraftRequest = from_val(request, "CraftRequest")?;
        let tok = self.inner.player().prepare_craft(req).map_err(map_err)?;
        to_val(&tok)
    }

    /// Commits a previously prepared craft token.
    #[napi]
    pub fn commit_prepared_craft(
        &mut self,
        token: Value,
        idempotency_key: String,
    ) -> Result<Value> {
        let tok: PreparedCraftToken = from_val(token, "PreparedCraftToken")?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .commit_prepared_craft(&tok, &idem)
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Posts an escrow-backed auction listing.
    #[napi]
    pub fn create_auction(&mut self, request: Value, idempotency_key: String) -> Result<Value> {
        let req: PostAuctionRequest = from_val(request, "PostAuctionRequest")?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .create_auction(&req, &idem)
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Places a bid on an active auction listing, refunding any outbid bidder atomically.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub fn place_bid(
        &mut self,
        realm_id: String,
        listing_id: String,
        bidder_account: String,
        receive_container: String,
        bid_amount: i64,
        idempotency_key: String,
        priority: Option<String>,
        bidder_character: Option<String>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let lid = parse_listing(&listing_id)?;
        let bidder = parse_account(&bidder_account)?;
        let ch = parse_opt_char(bidder_character)?;
        let cont = parse_container(&receive_container)?;
        let prio = parse_priority(priority)?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .place_bid(&realm, lid, &bidder, ch, cont, bid_amount, prio, &idem)
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Executes an instant buyout on an active auction listing.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub fn buyout_auction(
        &mut self,
        realm_id: String,
        listing_id: String,
        buyer_account: String,
        receive_container: String,
        idempotency_key: String,
        priority: Option<String>,
        buyer_character: Option<String>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let lid = parse_listing(&listing_id)?;
        let buyer = parse_account(&buyer_account)?;
        let ch = parse_opt_char(buyer_character)?;
        let cont = parse_container(&receive_container)?;
        let prio = parse_priority(priority)?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .buyout_auction(&realm, lid, &buyer, ch, cont, prio, &idem)
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Lock-free Prepare step returning a TOCTOU-safe `PreparedAuctionBuyoutToken`.
    #[napi]
    pub fn prepare_auction_buyout(
        &mut self,
        realm_id: String,
        listing_id: String,
        buyer_account: String,
        receive_container: String,
        buyer_character: Option<String>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let lid = parse_listing(&listing_id)?;
        let buyer = parse_account(&buyer_account)?;
        let ch = parse_opt_char(buyer_character)?;
        let cont = parse_container(&receive_container)?;
        let tok = self
            .inner
            .player()
            .prepare_auction_buyout(&realm, lid, buyer, ch, cont)
            .map_err(map_err)?;
        to_val(&tok)
    }

    /// Commits a previously prepared auction buyout token.
    #[napi]
    pub fn commit_prepared_auction_buyout(
        &mut self,
        token: Value,
        idempotency_key: String,
        priority: Option<String>,
    ) -> Result<Value> {
        let tok: PreparedAuctionBuyoutToken = from_val(token, "PreparedAuctionBuyoutToken")?;
        let prio = parse_priority(priority)?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .commit_prepared_auction_buyout(&tok, prio, &idem)
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Cancels an active listing with zero bids.
    #[napi]
    pub fn cancel_auction(
        &mut self,
        realm_id: String,
        listing_id: String,
        seller_account: String,
        idempotency_key: String,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let lid = parse_listing(&listing_id)?;
        let seller = parse_account(&seller_account)?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .cancel_auction(&realm, lid, &seller, &idem)
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Searches active auction listings via the CQRS projection.
    #[napi]
    pub fn search_auctions(&mut self, filter: Value) -> Result<Value> {
        let f: AuctionSearchFilter = from_val(filter, "AuctionSearchFilter")?;
        to_val(&self.inner.player().search_auctions(&f))
    }

    /// Sets or updates a live-patch template grandfathering rule.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub fn set_template_rule(
        &mut self,
        operator_id: String,
        reason: String,
        realm_id: String,
        template_id: String,
        max_stack_size: Option<i64>,
        binding_policy: Option<String>,
        retired: Option<bool>,
        frozen: Option<bool>,
    ) -> Result<()> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let rule = TemplateRule {
            realm_id: parse_realm(&realm_id)?,
            template_id: parse_template(&template_id)?,
            max_stack_size: max_stack_size.unwrap_or(999),
            binding_policy: parse_binding(binding_policy)?,
            retired: retired.unwrap_or(false),
            frozen: frozen.unwrap_or(false),
        };
        self.inner
            .admin()
            .set_template_rule(&ctx, rule)
            .map_err(map_err)
    }

    /// Pauses or unpauses P2P trading in a realm.
    #[napi]
    pub fn set_trading_paused(
        &mut self,
        operator_id: String,
        reason: String,
        realm_id: String,
        paused: bool,
    ) -> Result<()> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        self.inner.admin().set_trading_paused(&ctx, &realm, paused);
        Ok(())
    }

    /// Pauses or unpauses auction house operations in a realm.
    #[napi]
    pub fn set_auctions_paused(
        &mut self,
        operator_id: String,
        reason: String,
        realm_id: String,
        paused: bool,
    ) -> Result<()> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        self.inner.admin().set_auctions_paused(&ctx, &realm, paused);
        Ok(())
    }

    /// Quarantines or unquarantines an account.
    #[napi]
    pub fn set_account_quarantine(
        &mut self,
        operator_id: String,
        reason: String,
        realm_id: String,
        account_id: String,
        quarantined: bool,
    ) -> Result<()> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let acc = parse_account(&account_id)?;
        self.inner
            .admin()
            .set_account_quarantine(&ctx, &realm, &acc, quarantined);
        Ok(())
    }

    /// Places a Delayed Payout Hold on an auction listing until `holdUntil` (RFC3339).
    #[napi]
    pub fn set_auction_payout_hold(
        &mut self,
        operator_id: String,
        reason: String,
        realm_id: String,
        listing_id: String,
        hold_until: String,
    ) -> Result<Value> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let lid = parse_listing(&listing_id)?;
        let until = parse_dt(&hold_until, "holdUntil")?;
        let res = self
            .inner
            .admin()
            .set_auction_payout_hold(&ctx, &realm, lid, until)
            .map_err(map_err)?;
        to_val(&res)
    }

    /// GDPR-anonymizes an account's external identity without mutating append-only ledger rows.
    #[napi]
    pub fn anonymize_subject(
        &mut self,
        operator_id: String,
        reason: String,
        realm_id: String,
        account_id: String,
    ) -> Result<Value> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let acc = parse_account(&account_id)?;
        let id = self
            .inner
            .admin()
            .anonymize_subject(&ctx, &realm, &acc)
            .map_err(map_err)?;
        to_val(&id)
    }

    /// Executes an audited 3-mode LiveOps rollback (`dry_run`, `strict`, `compensating`).
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub fn rollback_tx(
        &mut self,
        operator_id: String,
        reason: String,
        realm_id: String,
        target_tx_id: String,
        mode: String,
        idempotency_key: String,
    ) -> Result<Value> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let tid = parse_tx(&target_tx_id)?;
        let m = parse_rollback_mode(&mode)?;
        let idem = parse_idem(&idempotency_key)?;
        let rep = self
            .inner
            .admin()
            .rollback_tx(&ctx, &realm, tid, m, &idem)
            .map_err(map_err)?;
        to_val(&rep)
    }

    /// Executes an audited IAP chargeback clawback by external `providerTxId`.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub fn execute_chargeback_clawback(
        &mut self,
        operator_id: String,
        reason: String,
        realm_id: String,
        provider_tx_id: String,
        idempotency_key: String,
        auto_quarantine: Option<bool>,
    ) -> Result<Value> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let ptx = parse_provider_tx(&provider_tx_id)?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .admin()
            .execute_chargeback_clawback(
                &ctx,
                &realm,
                &ptx,
                auto_quarantine.unwrap_or(false),
                &idem,
            )
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Sweeps expired P2P trades.
    #[napi]
    pub fn sweep_expired_trades(&mut self, batch_size: Option<u32>) -> Result<u32> {
        let n = self
            .inner
            .sweeper()
            .sweep_expired_trades(batch_size.unwrap_or(100) as usize)
            .map_err(map_err)?;
        Ok(u32::try_from(n).unwrap_or(u32::MAX))
    }

    /// Sweeps expired custom item locks.
    #[napi]
    pub fn sweep_expired_locks(&mut self) -> u32 {
        u32::try_from(self.inner.sweeper().sweep_expired_locks()).unwrap_or(u32::MAX)
    }

    /// Sweeps expired auctions.
    #[napi]
    pub fn sweep_expired_auctions(&mut self, batch_size: Option<u32>) -> Result<u32> {
        let n = self
            .inner
            .sweeper()
            .sweep_expired_auctions(batch_size.unwrap_or(100) as usize)
            .map_err(map_err)?;
        Ok(u32::try_from(n).unwrap_or(u32::MAX))
    }

    /// Releases matured delayed auction payouts.
    #[napi]
    pub fn sweep_due_auction_payouts(&mut self, batch_size: Option<u32>) -> Result<u32> {
        let n = self
            .inner
            .sweeper()
            .sweep_due_auction_payouts(batch_size.unwrap_or(100) as usize)
            .map_err(map_err)?;
        Ok(u32::try_from(n).unwrap_or(u32::MAX))
    }

    /// Forensic cursor-paginated replay of a P2P trade timeline.
    #[napi]
    pub fn debug_trade(
        &self,
        realm_id: String,
        trade_id: String,
        cursor: Option<String>,
        limit: Option<u32>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let tid = parse_trade(&trade_id)?;
        let page = self
            .inner
            .debug()
            .debug_trade(
                &realm,
                tid,
                cursor.as_deref(),
                limit.unwrap_or(100) as usize,
            )
            .map_err(map_err)?;
        to_val(&page)
    }

    /// Forensic cursor-paginated replay of an auction listing timeline.
    #[napi]
    pub fn debug_listing(
        &self,
        realm_id: String,
        listing_id: String,
        cursor: Option<String>,
        limit: Option<u32>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let lid = parse_listing(&listing_id)?;
        let page = self
            .inner
            .debug()
            .debug_listing(
                &realm,
                lid,
                cursor.as_deref(),
                limit.unwrap_or(100) as usize,
            )
            .map_err(map_err)?;
        to_val(&page)
    }

    /// Forensic cursor-paginated lineage tree of an item instance.
    #[napi]
    pub fn trace_item(
        &self,
        realm_id: String,
        instance_id: String,
        cursor: Option<String>,
        limit: Option<u32>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let iid = parse_instance(&instance_id)?;
        let page = self
            .inner
            .debug()
            .trace_item(
                &realm,
                iid,
                cursor.as_deref(),
                limit.unwrap_or(100) as usize,
            )
            .map_err(map_err)?;
        to_val(&page)
    }

    /// Forensic cursor-paginated chronological timeline for an account (or opaque SubjectId UUID).
    #[napi]
    pub fn debug_player(
        &self,
        realm_id: String,
        account_id: String,
        from_ts: Option<String>,
        to_ts: Option<String>,
        cursor: Option<String>,
        limit: Option<u32>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let acc = parse_account(&account_id)?;
        let from_dt = parse_opt_dt(from_ts, "fromTs")?;
        let to_dt = parse_opt_dt(to_ts, "toTs")?;
        let page = self
            .inner
            .debug()
            .debug_player(
                &realm,
                &acc,
                from_dt,
                to_dt,
                cursor.as_deref(),
                limit.unwrap_or(100) as usize,
            )
            .map_err(map_err)?;
        to_val(&page)
    }
}

/// Production PostgreSQL-backed Trademaster economy engine returning native JS `Promise`s.
#[napi]
pub struct PgEconomy {
    pub(crate) inner: RustPgEconomy,
}

#[napi]
impl PgEconomy {
    /// Connects to PostgreSQL using `databaseUrl` and optional schema/pool tuning.
    #[napi]
    pub async fn connect(
        database_url: String,
        schema: Option<String>,
        max_connections: Option<u32>,
        pgbouncer_transaction_pooling: Option<bool>,
    ) -> Result<Self> {
        let mut cfg = PgConfig::with_schema(schema.as_deref().unwrap_or("ledger"));
        if let Some(m) = max_connections {
            cfg.max_connections = m;
        }
        if let Some(p) = pgbouncer_transaction_pooling {
            cfg.pgbouncer_transaction_pooling = p;
        }
        let inner = RustPgEconomy::connect(&database_url, cfg)
            .await
            .map_err(map_err)?;
        Ok(Self { inner })
    }

    /// Returns the configured PostgreSQL schema namespace.
    #[napi]
    pub fn schema(&self) -> String {
        self.inner.config().schema.clone()
    }

    /// Runs embedded idempotent schema migrations and pre-creates weekly partitions.
    #[napi]
    pub async fn migrate(&self) -> Result<()> {
        let econ = self.inner.clone();
        econ.migrate().await.map_err(map_err)
    }

    /// Runs global conservation-of-mass, lock bijection, and escrow verification under `REPEATABLE READ`.
    #[napi]
    pub async fn verify_invariants(&self) -> Result<Value> {
        let rep = self
            .inner
            .admin()
            .verify_invariants()
            .await
            .map_err(map_err)?;
        to_val(&rep)
    }

    /// Writes periodic `REPEATABLE READ` balance checkpoints per `(realm, currency)`.
    #[napi]
    pub async fn write_balance_checkpoints(&self) -> Result<Value> {
        let cps = self
            .inner
            .admin()
            .write_balance_checkpoints()
            .await
            .map_err(map_err)?;
        to_val(&cps)
    }

    /// Returns total non-expired spendable currency balance for an account/character.
    #[napi]
    pub async fn spendable_balance(
        &self,
        realm_id: String,
        account_id: String,
        currency_id: String,
        character_id: Option<String>,
    ) -> Result<i64> {
        let realm = parse_realm(&realm_id)?;
        let acc = parse_account(&account_id)?;
        let ch = parse_opt_char(character_id)?;
        let cur = parse_currency(&currency_id)?;
        self.inner
            .player()
            .spendable_balance(&realm, &acc, ch.as_ref(), &cur)
            .await
            .map_err(map_err)
    }

    /// Reads an item instance by UUID, returning `null` if absent.
    #[napi]
    pub async fn get_item(&self, realm_id: String, instance_id: String) -> Result<Option<Value>> {
        let realm = parse_realm(&realm_id)?;
        let iid = parse_instance(&instance_id)?;
        let item = self
            .inner
            .player()
            .get_item(&realm, iid)
            .await
            .map_err(map_err)?;
        item.as_ref().map(to_val).transpose()
    }

    /// Reads an auction listing by UUID, returning `null` if absent.
    #[napi]
    pub async fn get_auction(&self, realm_id: String, listing_id: String) -> Result<Option<Value>> {
        let realm = parse_realm(&realm_id)?;
        let lid = parse_listing(&listing_id)?;
        let listing = self
            .inner
            .player()
            .get_auction(&realm, lid)
            .await
            .map_err(map_err)?;
        listing.as_ref().map(to_val).transpose()
    }

    /// Audited admin grant of currency into `paid`, `free`, or `promo_expiring` buckets.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub async fn grant_currency(
        &self,
        operator_id: String,
        reason: String,
        realm_id: String,
        account_id: String,
        currency_id: String,
        amount: i64,
        idempotency_key: String,
        bucket: Option<String>,
        character_id: Option<String>,
        expires_at: Option<String>,
    ) -> Result<Value> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let acc = parse_account(&account_id)?;
        let ch = parse_opt_char(character_id)?;
        let cur = parse_currency(&currency_id)?;
        let b = parse_bucket(bucket, "free")?;
        let exp = parse_opt_dt(expires_at, "expiresAt")?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .admin()
            .grant_currency(&ctx, &realm, &acc, ch.as_ref(), &cur, b, exp, amount, &idem)
            .await
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Audited admin IAP currency grant linked to an external `providerTxId`.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub async fn grant_currency_with_provider(
        &self,
        operator_id: String,
        reason: String,
        realm_id: String,
        provider_tx_id: String,
        account_id: String,
        currency_id: String,
        amount: i64,
        idempotency_key: String,
        bucket: Option<String>,
        character_id: Option<String>,
        expires_at: Option<String>,
    ) -> Result<Value> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let ptx = parse_provider_tx(&provider_tx_id)?;
        let acc = parse_account(&account_id)?;
        let ch = parse_opt_char(character_id)?;
        let cur = parse_currency(&currency_id)?;
        let b = parse_bucket(bucket, "paid")?;
        let exp = parse_opt_dt(expires_at, "expiresAt")?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .admin()
            .grant_currency_with_provider(
                &ctx,
                &realm,
                &ptx,
                &acc,
                ch.as_ref(),
                &cur,
                b,
                exp,
                amount,
                &idem,
            )
            .await
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Transfers currency between accounts preserving paid/free/promo bucket provenance.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub async fn transfer_currency(
        &self,
        realm_id: String,
        from_account: String,
        to_account: String,
        currency_id: String,
        amount: i64,
        idempotency_key: String,
        priority: Option<String>,
        from_character: Option<String>,
        to_character: Option<String>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let from_acc = parse_account(&from_account)?;
        let to_acc = parse_account(&to_account)?;
        let from_ch = parse_opt_char(from_character)?;
        let to_ch = parse_opt_char(to_character)?;
        let cur = parse_currency(&currency_id)?;
        let prio = parse_priority(priority)?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .transfer_currency(
                &realm,
                &from_acc,
                from_ch.as_ref(),
                &to_acc,
                to_ch.as_ref(),
                &cur,
                amount,
                prio,
                &idem,
            )
            .await
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Audited admin minting of a new item instance.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub async fn mint_item(
        &self,
        operator_id: String,
        reason: String,
        realm_id: String,
        template_id: String,
        account_id: String,
        container_id: String,
        quantity: i64,
        idempotency_key: String,
        binding_policy: Option<String>,
        metadata: Option<Value>,
        character_id: Option<String>,
    ) -> Result<Value> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let tpl = parse_template(&template_id)?;
        let acc = parse_account(&account_id)?;
        let ch = parse_opt_char(character_id)?;
        let cont = parse_container(&container_id)?;
        let bind = parse_binding(binding_policy)?;
        let meta = metadata.unwrap_or_else(|| json!({}));
        let idem = parse_idem(&idempotency_key)?;
        let item = self
            .inner
            .admin()
            .mint_item(
                &ctx,
                &realm,
                &tpl,
                &acc,
                ch.as_ref(),
                &cont,
                quantity,
                bind,
                meta,
                &idem,
            )
            .await
            .map_err(map_err)?;
        to_val(&item)
    }

    /// Audited admin burn of `quantity` units from an item stack.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub async fn burn_item(
        &self,
        operator_id: String,
        reason: String,
        realm_id: String,
        instance_id: String,
        quantity: i64,
        idempotency_key: String,
    ) -> Result<Option<Value>> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let iid = parse_instance(&instance_id)?;
        let idem = parse_idem(&idempotency_key)?;
        let rem = self
            .inner
            .admin()
            .burn_item(&ctx, &realm, iid, quantity, &idem)
            .await
            .map_err(map_err)?;
        rem.as_ref().map(to_val).transpose()
    }

    /// Transfers an item instance between accounts/characters/containers.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub async fn transfer_item(
        &self,
        realm_id: String,
        actor_account: String,
        instance_id: String,
        to_account: String,
        to_container: String,
        idempotency_key: String,
        to_character: Option<String>,
        expected_version: Option<i64>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let iid = parse_instance(&instance_id)?;
        let to_acc = parse_account(&to_account)?;
        let to_ch = parse_opt_char(to_character)?;
        let to_cont = parse_container(&to_container)?;
        let idem = parse_idem(&idempotency_key)?;
        let item = self
            .inner
            .player()
            .transfer_item(
                &realm,
                &actor,
                iid,
                &to_acc,
                to_ch.as_ref(),
                &to_cont,
                expected_version,
                &idem,
            )
            .await
            .map_err(map_err)?;
        to_val(&item)
    }

    /// Lock-free Prepare step returning a TOCTOU-safe `PreparedTransferToken`.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub async fn prepare_transfer_item(
        &self,
        realm_id: String,
        actor_account: String,
        instance_id: String,
        to_account: String,
        to_container: String,
        to_character: Option<String>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let iid = parse_instance(&instance_id)?;
        let to_acc = parse_account(&to_account)?;
        let to_ch = parse_opt_char(to_character)?;
        let to_cont = parse_container(&to_container)?;
        let tok = self
            .inner
            .player()
            .prepare_transfer_item(&realm, &actor, iid, &to_acc, to_ch.as_ref(), &to_cont)
            .await
            .map_err(map_err)?;
        to_val(&tok)
    }

    /// Commits a previously prepared transfer token, re-verifying all TOCTOU preconditions.
    #[napi]
    pub async fn commit_prepared_transfer(
        &self,
        token: Value,
        idempotency_key: String,
    ) -> Result<Value> {
        let tok: PreparedTransferToken = from_val(token, "PreparedTransferToken")?;
        let idem = parse_idem(&idempotency_key)?;
        let item = self
            .inner
            .player()
            .commit_prepared_transfer(&tok, &idem)
            .await
            .map_err(map_err)?;
        to_val(&item)
    }

    /// Splits `splitQty` units out of an existing stack into a new child instance.
    #[napi]
    pub async fn split_item(
        &self,
        realm_id: String,
        actor_account: String,
        instance_id: String,
        split_qty: i64,
        idempotency_key: String,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let iid = parse_instance(&instance_id)?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .split_item(&realm, &actor, iid, split_qty, &idem)
            .await
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Merges `sourceId` into `targetId`.
    #[napi]
    pub async fn merge_items(
        &self,
        realm_id: String,
        actor_account: String,
        source_id: String,
        target_id: String,
        idempotency_key: String,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let src = parse_instance(&source_id)?;
        let dst = parse_instance(&target_id)?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .merge_items(&realm, &actor, src, dst, &idem)
            .await
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Updates JSONB item metadata with optimistic version check and optional partial stack split.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub async fn update_metadata(
        &self,
        realm_id: String,
        actor_account: String,
        instance_id: String,
        expected_version: i64,
        patch_value: Value,
        idempotency_key: String,
        mode: Option<String>,
        affect_quantity: Option<i64>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let iid = parse_instance(&instance_id)?;
        let patch = parse_patch(mode, patch_value)?;
        let idem = parse_idem(&idempotency_key)?;
        let item = self
            .inner
            .player()
            .update_metadata(
                &realm,
                &actor,
                iid,
                expected_version,
                affect_quantity,
                patch,
                &idem,
            )
            .await
            .map_err(map_err)?;
        to_val(&item)
    }

    /// Places a custom expiring lock on an item.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub async fn lock_item(
        &self,
        realm_id: String,
        actor_account: String,
        instance_id: String,
        lock_kind: String,
        lock_ref: String,
        idempotency_key: String,
        expires_at: Option<String>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let iid = parse_instance(&instance_id)?;
        let kind = parse_lock_kind(&lock_kind)?;
        let lref = parse_lock_ref(&lock_ref)?;
        let exp = parse_opt_dt(expires_at, "expiresAt")?;
        let idem = parse_idem(&idempotency_key)?;
        let item = self
            .inner
            .player()
            .lock_item(&realm, &actor, iid, kind, &lref, exp, &idem)
            .await
            .map_err(map_err)?;
        to_val(&item)
    }

    /// Releases a non-trade/non-auction lock when `lockRef` matches.
    #[napi]
    pub async fn unlock_item(
        &self,
        realm_id: String,
        actor_account: String,
        instance_id: String,
        lock_ref: String,
        idempotency_key: String,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let iid = parse_instance(&instance_id)?;
        let lref = parse_lock_ref(&lock_ref)?;
        let idem = parse_idem(&idempotency_key)?;
        let item = self
            .inner
            .player()
            .unlock_item(&realm, &actor, iid, &lref, &idem)
            .await
            .map_err(map_err)?;
        to_val(&item)
    }

    /// Force-unlocks a custom-locked item (refuses active trade/auction locks).
    #[napi]
    pub async fn force_unlock_item(
        &self,
        operator_id: String,
        reason: String,
        realm_id: String,
        instance_id: String,
    ) -> Result<Value> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let iid = parse_instance(&instance_id)?;
        let item = self
            .inner
            .admin()
            .force_unlock_item(&ctx, &realm, iid)
            .await
            .map_err(map_err)?;
        to_val(&item)
    }

    /// Opens an escrow-backed P2P trade session between two players.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub async fn open_trade(
        &self,
        realm_id: String,
        initiator_account: String,
        counterparty_account: String,
        ttl_secs: i64,
        idempotency_key: String,
        initiator_character: Option<String>,
        counterparty_character: Option<String>,
        initiator_receive_container: Option<String>,
        counterparty_receive_container: Option<String>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let init_acc = parse_account(&initiator_account)?;
        let cp_acc = parse_account(&counterparty_account)?;
        let init_ch = parse_opt_char(initiator_character)?;
        let cp_ch = parse_opt_char(counterparty_character)?;
        let idem = parse_idem(&idempotency_key)?;
        let ttl = Duration::seconds(ttl_secs);
        let trade =
            if initiator_receive_container.is_some() || counterparty_receive_container.is_some() {
                let init_recv =
                    parse_container(initiator_receive_container.as_deref().unwrap_or("backpack"))?;
                let cp_recv = parse_container(
                    counterparty_receive_container
                        .as_deref()
                        .unwrap_or("backpack"),
                )?;
                self.inner
                    .player()
                    .open_trade_with_containers(
                        &realm,
                        &init_acc,
                        init_ch.as_ref(),
                        &init_recv,
                        &cp_acc,
                        cp_ch.as_ref(),
                        &cp_recv,
                        ttl,
                        &idem,
                    )
                    .await
                    .map_err(map_err)?
            } else {
                self.inner
                    .player()
                    .open_trade(
                        &realm,
                        &init_acc,
                        init_ch.as_ref(),
                        &cp_acc,
                        cp_ch.as_ref(),
                        ttl,
                        &idem,
                    )
                    .await
                    .map_err(map_err)?
            };
        to_val(&trade)
    }

    /// Escrows an item into an open P2P trade.
    #[napi]
    pub async fn add_trade_item(
        &self,
        realm_id: String,
        actor_account: String,
        trade_id: String,
        instance_id: String,
        idempotency_key: String,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let tid = parse_trade(&trade_id)?;
        let iid = parse_instance(&instance_id)?;
        let idem = parse_idem(&idempotency_key)?;
        let trade = self
            .inner
            .player()
            .add_trade_item(&realm, &actor, tid, iid, &idem)
            .await
            .map_err(map_err)?;
        to_val(&trade)
    }

    /// Removes an offered item from an open P2P trade.
    #[napi]
    pub async fn remove_trade_item(
        &self,
        realm_id: String,
        actor_account: String,
        trade_id: String,
        instance_id: String,
        idempotency_key: String,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let tid = parse_trade(&trade_id)?;
        let iid = parse_instance(&instance_id)?;
        let idem = parse_idem(&idempotency_key)?;
        let trade = self
            .inner
            .player()
            .remove_trade_item(&realm, &actor, tid, iid, &idem)
            .await
            .map_err(map_err)?;
        to_val(&trade)
    }

    /// Sets escrowed currency offered by `actorAccount` in a P2P trade.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub async fn set_trade_currency(
        &self,
        realm_id: String,
        actor_account: String,
        trade_id: String,
        currency_id: String,
        amount: i64,
        idempotency_key: String,
        priority: Option<String>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let tid = parse_trade(&trade_id)?;
        let cur = parse_currency(&currency_id)?;
        let prio = parse_priority(priority)?;
        let idem = parse_idem(&idempotency_key)?;
        let trade = self
            .inner
            .player()
            .set_trade_currency(&realm, &actor, tid, &cur, amount, prio, &idem)
            .await
            .map_err(map_err)?;
        to_val(&trade)
    }

    /// Confirms a trade at `expectedRevision`.
    #[napi]
    pub async fn confirm_trade(
        &self,
        realm_id: String,
        actor_account: String,
        trade_id: String,
        expected_revision: i64,
        idempotency_key: String,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let tid = parse_trade(&trade_id)?;
        let idem = parse_idem(&idempotency_key)?;
        let trade = self
            .inner
            .player()
            .confirm_trade(&realm, &actor, tid, expected_revision, &idem)
            .await
            .map_err(map_err)?;
        to_val(&trade)
    }

    /// Atomically commits a mutually confirmed P2P trade at `expectedRevision`.
    #[napi]
    pub async fn commit_trade(
        &self,
        realm_id: String,
        actor_account: String,
        trade_id: String,
        expected_revision: i64,
        idempotency_key: String,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let tid = parse_trade(&trade_id)?;
        let idem = parse_idem(&idempotency_key)?;
        let trade = self
            .inner
            .player()
            .commit_trade(&realm, &actor, tid, expected_revision, &idem)
            .await
            .map_err(map_err)?;
        to_val(&trade)
    }

    /// Lock-free Prepare step returning a TOCTOU-safe `PreparedTradeCommitToken`.
    #[napi]
    pub async fn prepare_trade_commit(
        &self,
        realm_id: String,
        trade_id: String,
        expected_revision: i64,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let tid = parse_trade(&trade_id)?;
        let tok = self
            .inner
            .player()
            .prepare_trade_commit(&realm, tid, expected_revision)
            .await
            .map_err(map_err)?;
        to_val(&tok)
    }

    /// Commits a previously prepared trade token.
    #[napi]
    pub async fn commit_prepared_trade(
        &self,
        actor_account: String,
        token: Value,
        idempotency_key: String,
    ) -> Result<Value> {
        let actor = parse_account(&actor_account)?;
        let tok: PreparedTradeCommitToken = from_val(token, "PreparedTradeCommitToken")?;
        let idem = parse_idem(&idempotency_key)?;
        let trade = self
            .inner
            .player()
            .commit_prepared_trade(&actor, &tok, &idem)
            .await
            .map_err(map_err)?;
        to_val(&trade)
    }

    /// Cancels an open P2P trade.
    #[napi]
    pub async fn cancel_trade(
        &self,
        realm_id: String,
        actor_account: String,
        trade_id: String,
        idempotency_key: String,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let actor = parse_account(&actor_account)?;
        let tid = parse_trade(&trade_id)?;
        let idem = parse_idem(&idempotency_key)?;
        let trade = self
            .inner
            .player()
            .cancel_trade(&realm, &actor, tid, &idem)
            .await
            .map_err(map_err)?;
        to_val(&trade)
    }

    /// Atomically executes a multi-stack crafting recipe with catalysts and currency fees.
    #[napi]
    pub async fn craft(&self, request: Value, idempotency_key: String) -> Result<Value> {
        let req: CraftRequest = from_val(request, "CraftRequest")?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .craft(&req, &idem)
            .await
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Lock-free Prepare step returning a TOCTOU-safe `PreparedCraftToken`.
    #[napi]
    pub async fn prepare_craft(&self, request: Value) -> Result<Value> {
        let req: CraftRequest = from_val(request, "CraftRequest")?;
        let tok = self
            .inner
            .player()
            .prepare_craft(req)
            .await
            .map_err(map_err)?;
        to_val(&tok)
    }

    /// Commits a previously prepared craft token.
    #[napi]
    pub async fn commit_prepared_craft(
        &self,
        token: Value,
        idempotency_key: String,
    ) -> Result<Value> {
        let tok: PreparedCraftToken = from_val(token, "PreparedCraftToken")?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .commit_prepared_craft(&tok, &idem)
            .await
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Posts an escrow-backed auction listing.
    #[napi]
    pub async fn create_auction(&self, request: Value, idempotency_key: String) -> Result<Value> {
        let req: PostAuctionRequest = from_val(request, "PostAuctionRequest")?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .create_auction(&req, &idem)
            .await
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Places a bid on an active auction listing, refunding any outbid bidder atomically.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub async fn place_bid(
        &self,
        realm_id: String,
        listing_id: String,
        bidder_account: String,
        receive_container: String,
        bid_amount: i64,
        idempotency_key: String,
        priority: Option<String>,
        bidder_character: Option<String>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let lid = parse_listing(&listing_id)?;
        let bidder = parse_account(&bidder_account)?;
        let ch = parse_opt_char(bidder_character)?;
        let cont = parse_container(&receive_container)?;
        let prio = parse_priority(priority)?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .place_bid(
                &realm,
                lid,
                &bidder,
                ch.as_ref(),
                &cont,
                bid_amount,
                prio,
                &idem,
            )
            .await
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Executes an instant buyout on an active auction listing.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub async fn buyout_auction(
        &self,
        realm_id: String,
        listing_id: String,
        buyer_account: String,
        receive_container: String,
        idempotency_key: String,
        priority: Option<String>,
        buyer_character: Option<String>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let lid = parse_listing(&listing_id)?;
        let buyer = parse_account(&buyer_account)?;
        let ch = parse_opt_char(buyer_character)?;
        let cont = parse_container(&receive_container)?;
        let prio = parse_priority(priority)?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .buyout_auction(&realm, lid, &buyer, ch.as_ref(), &cont, prio, &idem)
            .await
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Lock-free Prepare step returning a TOCTOU-safe `PreparedAuctionBuyoutToken`.
    #[napi]
    pub async fn prepare_auction_buyout(
        &self,
        realm_id: String,
        listing_id: String,
        buyer_account: String,
        receive_container: String,
        buyer_character: Option<String>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let lid = parse_listing(&listing_id)?;
        let buyer = parse_account(&buyer_account)?;
        let ch = parse_opt_char(buyer_character)?;
        let cont = parse_container(&receive_container)?;
        let tok = self
            .inner
            .player()
            .prepare_auction_buyout(&realm, lid, buyer, ch, cont)
            .await
            .map_err(map_err)?;
        to_val(&tok)
    }

    /// Commits a previously prepared auction buyout token.
    #[napi]
    pub async fn commit_prepared_auction_buyout(
        &self,
        token: Value,
        idempotency_key: String,
        priority: Option<String>,
    ) -> Result<Value> {
        let tok: PreparedAuctionBuyoutToken = from_val(token, "PreparedAuctionBuyoutToken")?;
        let prio = parse_priority(priority)?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .commit_prepared_auction_buyout(&tok, prio, &idem)
            .await
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Cancels an active listing with zero bids.
    #[napi]
    pub async fn cancel_auction(
        &self,
        realm_id: String,
        listing_id: String,
        seller_account: String,
        idempotency_key: String,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let lid = parse_listing(&listing_id)?;
        let seller = parse_account(&seller_account)?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .player()
            .cancel_auction(&realm, lid, &seller, &idem)
            .await
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Queries the CQRS `auction_search_projection` without locking hot auction rows.
    #[napi]
    pub async fn search_auctions(&self, filter: Value) -> Result<Value> {
        let f: AuctionSearchFilter = from_val(filter, "AuctionSearchFilter")?;
        let rows = self
            .inner
            .player()
            .search_auctions(&f)
            .await
            .map_err(map_err)?;
        to_val(&rows)
    }

    /// Sets or updates a live-patch template grandfathering rule.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub async fn set_template_rule(
        &self,
        operator_id: String,
        reason: String,
        realm_id: String,
        template_id: String,
        max_stack_size: Option<i64>,
        binding_policy: Option<String>,
        retired: Option<bool>,
        frozen: Option<bool>,
    ) -> Result<()> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let rule = TemplateRule {
            realm_id: parse_realm(&realm_id)?,
            template_id: parse_template(&template_id)?,
            max_stack_size: max_stack_size.unwrap_or(999),
            binding_policy: parse_binding(binding_policy)?,
            retired: retired.unwrap_or(false),
            frozen: frozen.unwrap_or(false),
        };
        self.inner
            .admin()
            .set_template_rule(&ctx, &rule)
            .await
            .map_err(map_err)
    }

    /// Pauses or unpauses P2P trading in a realm.
    #[napi]
    pub async fn set_trading_paused(
        &self,
        operator_id: String,
        reason: String,
        realm_id: String,
        paused: bool,
    ) -> Result<()> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        self.inner
            .admin()
            .set_trading_paused(&ctx, &realm, paused)
            .await
            .map_err(map_err)
    }

    /// Pauses or unpauses auction house operations in a realm.
    #[napi]
    pub async fn set_auctions_paused(
        &self,
        operator_id: String,
        reason: String,
        realm_id: String,
        paused: bool,
    ) -> Result<()> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        self.inner
            .admin()
            .set_auctions_paused(&ctx, &realm, paused)
            .await
            .map_err(map_err)
    }

    /// Quarantines or unquarantines an account.
    #[napi]
    pub async fn set_account_quarantine(
        &self,
        operator_id: String,
        reason: String,
        realm_id: String,
        account_id: String,
        quarantined: bool,
    ) -> Result<()> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let acc = parse_account(&account_id)?;
        self.inner
            .admin()
            .set_account_quarantine(&ctx, &realm, &acc, quarantined)
            .await
            .map_err(map_err)
    }

    /// Places a Delayed Payout Hold on an auction listing until `holdUntil` (RFC3339).
    #[napi]
    pub async fn set_auction_payout_hold(
        &self,
        operator_id: String,
        reason: String,
        realm_id: String,
        listing_id: String,
        hold_until: String,
    ) -> Result<Value> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let lid = parse_listing(&listing_id)?;
        let until = parse_dt(&hold_until, "holdUntil")?;
        let res = self
            .inner
            .admin()
            .set_auction_payout_hold(&ctx, &realm, lid, until)
            .await
            .map_err(map_err)?;
        to_val(&res)
    }

    /// GDPR-anonymizes an account's external identity without mutating append-only ledger rows.
    #[napi]
    pub async fn anonymize_subject(
        &self,
        operator_id: String,
        reason: String,
        realm_id: String,
        account_id: String,
    ) -> Result<Value> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let acc = parse_account(&account_id)?;
        let id = self
            .inner
            .admin()
            .anonymize_subject(&ctx, &realm, &acc)
            .await
            .map_err(map_err)?;
        to_val(&id)
    }

    /// Executes an audited 3-mode LiveOps rollback (`dry_run`, `strict`, `compensating`).
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub async fn rollback_tx(
        &self,
        operator_id: String,
        reason: String,
        realm_id: String,
        target_tx_id: String,
        mode: String,
        idempotency_key: String,
    ) -> Result<Value> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let tid = parse_tx(&target_tx_id)?;
        let m = parse_rollback_mode(&mode)?;
        let idem = parse_idem(&idempotency_key)?;
        let rep = self
            .inner
            .admin()
            .rollback_tx(&ctx, &realm, tid, m, &idem)
            .await
            .map_err(map_err)?;
        to_val(&rep)
    }

    /// Executes an audited IAP chargeback clawback by external `providerTxId`.
    #[allow(clippy::too_many_arguments)]
    #[napi]
    pub async fn execute_chargeback_clawback(
        &self,
        operator_id: String,
        reason: String,
        realm_id: String,
        provider_tx_id: String,
        idempotency_key: String,
        auto_quarantine: Option<bool>,
    ) -> Result<Value> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let ptx = parse_provider_tx(&provider_tx_id)?;
        let idem = parse_idem(&idempotency_key)?;
        let res = self
            .inner
            .admin()
            .execute_chargeback_clawback(
                &ctx,
                &realm,
                &ptx,
                auto_quarantine.unwrap_or(false),
                &idem,
            )
            .await
            .map_err(map_err)?;
        to_val(&res)
    }

    /// Patch-day hook clearing stale market baselines and opening a discovery window.
    #[napi]
    pub async fn reset_market_baseline(
        &self,
        operator_id: String,
        reason: String,
        realm_id: String,
        template_ids: Vec<String>,
        discovery_hours: Option<i64>,
    ) -> Result<i64> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let tpls: Vec<TemplateId> = template_ids
            .iter()
            .map(|s| parse_template(s))
            .collect::<Result<_>>()?;
        let updated = self
            .inner
            .admin()
            .reset_market_baseline(
                &ctx,
                &realm,
                &tpls,
                Duration::hours(discovery_hours.unwrap_or(24)),
            )
            .await
            .map_err(map_err)?;
        Ok(i64::try_from(updated).unwrap_or(i64::MAX))
    }

    /// Sweeps expired P2P trades.
    #[napi]
    pub async fn sweep_expired_trades(&self, batch_size: Option<i64>) -> Result<u32> {
        let n = self
            .inner
            .sweeper()
            .sweep_expired_trades(batch_size.unwrap_or(100))
            .await
            .map_err(map_err)?;
        Ok(u32::try_from(n).unwrap_or(u32::MAX))
    }

    /// Sweeps expired custom item locks.
    #[napi]
    pub async fn sweep_expired_locks(&self, batch_size: Option<i64>) -> Result<i64> {
        let n = self
            .inner
            .sweeper()
            .sweep_expired_locks(batch_size.unwrap_or(100))
            .await
            .map_err(map_err)?;
        Ok(i64::try_from(n).unwrap_or(i64::MAX))
    }

    /// Sweeps expired auctions.
    #[napi]
    pub async fn sweep_expired_auctions(&self, batch_size: Option<i64>) -> Result<u32> {
        let n = self
            .inner
            .sweeper()
            .sweep_expired_auctions(batch_size.unwrap_or(100))
            .await
            .map_err(map_err)?;
        Ok(u32::try_from(n).unwrap_or(u32::MAX))
    }

    /// Releases matured delayed auction payouts.
    #[napi]
    pub async fn sweep_due_auction_payouts(&self, batch_size: Option<i64>) -> Result<u32> {
        let n = self
            .inner
            .sweeper()
            .sweep_due_auction_payouts(batch_size.unwrap_or(100))
            .await
            .map_err(map_err)?;
        Ok(u32::try_from(n).unwrap_or(u32::MAX))
    }

    /// Runs advisory-locked singleton maintenance (weekly partition pre-creation & idempotency pruning).
    #[napi]
    pub async fn maintain_singleton(&self) -> Result<Value> {
        let rep = self
            .inner
            .sweeper()
            .maintain_singleton()
            .await
            .map_err(map_err)?;
        to_val(&rep)
    }

    /// Detaches weekly partitions older than `retentionDays` for zero-vacuum Parquet/S3 archival.
    #[napi]
    pub async fn detach_expired_partitions(
        &self,
        retention_days: Option<i64>,
    ) -> Result<Vec<String>> {
        self.inner
            .sweeper()
            .detach_expired_partitions(retention_days.unwrap_or(90))
            .await
            .map_err(map_err)
    }

    /// Forensic cursor-paginated replay of a P2P trade timeline.
    #[napi]
    pub async fn debug_trade(
        &self,
        realm_id: String,
        trade_id: String,
        cursor: Option<String>,
        limit: Option<u32>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let tid = parse_trade(&trade_id)?;
        let page = self
            .inner
            .debug()
            .debug_trade(
                &realm,
                tid,
                cursor.as_deref(),
                limit.unwrap_or(100) as usize,
            )
            .await
            .map_err(map_err)?;
        to_val(&page)
    }

    /// Forensic cursor-paginated replay of an auction listing timeline.
    #[napi]
    pub async fn debug_listing(
        &self,
        realm_id: String,
        listing_id: String,
        cursor: Option<String>,
        limit: Option<u32>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let lid = parse_listing(&listing_id)?;
        let page = self
            .inner
            .debug()
            .debug_listing(
                &realm,
                lid,
                cursor.as_deref(),
                limit.unwrap_or(100) as usize,
            )
            .await
            .map_err(map_err)?;
        to_val(&page)
    }

    /// Forensic cursor-paginated lineage tree of an item instance.
    #[napi]
    pub async fn trace_item(
        &self,
        realm_id: String,
        instance_id: String,
        cursor: Option<String>,
        limit: Option<u32>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let iid = parse_instance(&instance_id)?;
        let page = self
            .inner
            .debug()
            .trace_item(
                &realm,
                iid,
                cursor.as_deref(),
                limit.unwrap_or(100) as usize,
            )
            .await
            .map_err(map_err)?;
        to_val(&page)
    }

    /// Forensic cursor-paginated chronological timeline for an account (or opaque SubjectId UUID).
    #[napi]
    pub async fn debug_player(
        &self,
        realm_id: String,
        account_id: String,
        from_ts: Option<String>,
        to_ts: Option<String>,
        cursor: Option<String>,
        limit: Option<u32>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let acc = parse_account(&account_id)?;
        let from_dt = parse_opt_dt(from_ts, "fromTs")?;
        let to_dt = parse_opt_dt(to_ts, "toTs")?;
        let page = self
            .inner
            .debug()
            .debug_player(
                &realm,
                &acc,
                from_dt,
                to_dt,
                cursor.as_deref(),
                limit.unwrap_or(100) as usize,
            )
            .await
            .map_err(map_err)?;
        to_val(&page)
    }
}

/// Async anti-RMT & gold-laundering risk engine consuming `outbox_events` off the hot path.
#[napi]
pub struct RiskEngine {
    inner: RustRiskEngine,
}

#[napi]
impl RiskEngine {
    /// Creates a `RiskEngine` attached to an existing `PgEconomy` handle.
    #[napi(constructor)]
    pub fn new(economy: &PgEconomy, config: Option<Value>) -> Result<Self> {
        let cfg = match config {
            Some(v) => from_val::<RiskConfig>(v, "RiskConfig")?,
            None => RiskConfig::default(),
        };
        Ok(Self {
            inner: RustRiskEngine::new(economy.inner.clone(), cfg),
        })
    }

    /// Recomputes 10% trimmed-median rolling market baselines under an advisory lock.
    #[napi]
    pub async fn refresh_baselines(&self) -> Result<u32> {
        let n = self.inner.refresh_baselines().await.map_err(map_err)?;
        Ok(u32::try_from(n).unwrap_or(u32::MAX))
    }

    /// Looks up a computed market price baseline for `(realm, template, bucket, currency)`.
    #[napi]
    pub async fn get_baseline(
        &self,
        realm_id: String,
        template_id: String,
        currency_id: String,
        valuation_bucket: Option<String>,
    ) -> Result<Option<Value>> {
        let realm = parse_realm(&realm_id)?;
        let tpl = parse_template(&template_id)?;
        let cur = parse_currency(&currency_id)?;
        let bucket = valuation_bucket.as_deref().unwrap_or("default");
        let base = self
            .inner
            .get_baseline(&realm, &tpl, bucket, &cur)
            .await
            .map_err(map_err)?;
        base.as_ref().map(to_val).transpose()
    }

    /// Consumes new outbox events for `consumerId`, evaluates all 7 RMT rules (optionally
    /// applying `contextTags` dampeners/multipliers), and emits risk flags.
    #[napi]
    pub async fn poll_outbox(
        &self,
        consumer_id: Option<String>,
        batch_size: Option<i64>,
        context_tags: Option<Value>,
    ) -> Result<Value> {
        let cid = consumer_id.as_deref().unwrap_or("default");
        let ctx_tags: ContextTags = match context_tags {
            Some(v) => from_val(v, "ContextTags")?,
            None => ContextTags::default(),
        };
        let flags = self
            .inner
            .poll_outbox_with_context(cid, batch_size.unwrap_or(200), |_, _| ctx_tags.clone())
            .await
            .map_err(map_err)?;
        to_val(&flags)
    }

    /// Lists recorded risk flags in a realm, optionally filtered by status.
    #[napi]
    pub async fn list_flags(
        &self,
        realm_id: String,
        status: Option<String>,
        limit: Option<i64>,
    ) -> Result<Value> {
        let realm = parse_realm(&realm_id)?;
        let st = status.as_deref().map(parse_risk_status).transpose()?;
        let flags = self
            .inner
            .list_flags(&realm, st, limit.unwrap_or(100))
            .await
            .map_err(map_err)?;
        to_val(&flags)
    }

    /// Resolves or triages a risk flag (`open`, `investigating`, `dismissed`, `confirmed`).
    #[napi]
    pub async fn resolve_flag(
        &self,
        operator_id: String,
        reason: String,
        realm_id: String,
        flag_id: String,
        status: String,
    ) -> Result<Value> {
        let ctx = parse_admin(&operator_id, &reason)?;
        let realm = parse_realm(&realm_id)?;
        let fid = parse_flag(&flag_id)?;
        let st = parse_risk_status(&status)?;
        let resolved = self
            .inner
            .resolve_flag(&ctx, &realm, fid, st)
            .await
            .map_err(map_err)?;
        to_val(&resolved)
    }
}
