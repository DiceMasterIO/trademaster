//! Synchronous in-memory deterministic Trademaster engine (`MemoryEngine`) exposed to Python.

use crate::args::{arg, sized};
use crate::convert::{
    flag, from_py, overlay, parse_account, parse_admin, parse_binding, parse_bucket, parse_char,
    parse_container, parse_currency, parse_datetime, parse_idem, parse_instance, parse_listing,
    parse_lock_kind, parse_lock_ref, parse_metadata_patch, parse_opt_char, parse_opt_datetime,
    parse_priority, parse_provider_tx, parse_realm, parse_rollback_mode, parse_template,
    parse_trade, parse_tx, py_to_json, search_filter, seconds_arg, text, to_py,
};
use crate::errors::{guard, guard_engine, invalid, map_err};
use crate::views::view;
use chrono::{Datelike, Utc};
use pyo3::prelude::*;
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use trademaster_domain::memory::{MemoryConfig, MemoryEngine as RustMemoryEngine};
use trademaster_domain::{
    AuctionSearchFilter, Clock, CraftRequest, PostAuctionRequest, PreparedAuctionBuyoutToken,
    PreparedCraftToken, PreparedTradeCommitToken, PreparedTransferToken, TemplateRule,
    TemplateRulePatch, VirtualClock,
};

/// Moves the clock, keeping it within the years RFC 3339 can express.
fn advance(clock: &VirtualClock, seconds: i64) -> PyResult<()> {
    let delta = seconds_arg("seconds", seconds)?;
    clock
        .now()
        .checked_add_signed(delta)
        .filter(|next| (0..=9999).contains(&next.year()))
        .ok_or_else(|| invalid("seconds", "would move the clock outside years 0000-9999"))?;
    clock.advance(delta);
    Ok(())
}

/// Pure Sans-I/O in-memory reference economy engine with deterministic `VirtualClock`.
///
/// Ideal for zero-database unit tests, game-design simulations, and deterministic replay.
#[pyclass(name = "MemoryEngine", subclass)]
pub struct PyMemoryEngine {
    clock: Arc<VirtualClock>,
    inner: RustMemoryEngine,
    poisoned: AtomicBool,
}

#[pymethods]
impl PyMemoryEngine {
    /// Creates a new in-memory economy engine anchored at `start_time` (RFC3339, default now
    /// UTC). Options left as `None` keep the engine's defaults.
    #[new]
    #[pyo3(signature = (start_time=None, max_open_trades_per_account=1, max_active_listings_per_account=20, prepared_token_ttl_secs=30, *, idempotency_ttl_secs=None, default_trade_receive_container=None, max_trade_ttl_secs=None, max_auction_duration_secs=None, auction_payout_review_window_secs=None, payout_screening=None, deterministic_ids=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        start_time: Option<&Bound<'_, PyAny>>,
        #[pyo3(from_py_with = arg::max_open_trades_per_account)] max_open_trades_per_account: i64,
        #[pyo3(from_py_with = arg::max_active_listings_per_account)]
        max_active_listings_per_account: i64,
        #[pyo3(from_py_with = arg::prepared_token_ttl_secs)] prepared_token_ttl_secs: i64,
        #[pyo3(from_py_with = arg::idempotency_ttl_secs)] idempotency_ttl_secs: Option<i64>,
        default_trade_receive_container: Option<&Bound<'_, PyAny>>,
        #[pyo3(from_py_with = arg::max_trade_ttl_secs)] max_trade_ttl_secs: Option<i64>,
        #[pyo3(from_py_with = arg::max_auction_duration_secs)] max_auction_duration_secs: Option<
            i64,
        >,
        #[pyo3(from_py_with = arg::auction_payout_review_window_secs)]
        auction_payout_review_window_secs: Option<i64>,
        payout_screening: Option<&Bound<'_, PyAny>>,
        deterministic_ids: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        guard(|| {
            let start = match start_time {
                Some(ts) => parse_datetime(&text(ts, "start_time")?, "start_time")?,
                None => Utc::now(),
            };
            let clock = Arc::new(VirtualClock::new(start));
            let mut cfg = MemoryConfig {
                max_open_trades_per_character: max_open_trades_per_account,
                max_active_listings_per_account,
                prepared_token_ttl: seconds_arg(
                    "prepared_token_ttl_secs",
                    prepared_token_ttl_secs,
                )?,
                ..Default::default()
            };
            for (target, field, value) in [
                (
                    &mut cfg.idempotency_ttl,
                    "idempotency_ttl_secs",
                    idempotency_ttl_secs,
                ),
                (
                    &mut cfg.max_trade_ttl,
                    "max_trade_ttl_secs",
                    max_trade_ttl_secs,
                ),
                (
                    &mut cfg.max_auction_duration,
                    "max_auction_duration_secs",
                    max_auction_duration_secs,
                ),
                (
                    &mut cfg.auction_payout_review_window,
                    "auction_payout_review_window_secs",
                    auction_payout_review_window_secs,
                ),
            ] {
                if let Some(secs) = value {
                    *target = seconds_arg(field, secs)?;
                }
            }
            if let Some(container) = default_trade_receive_container {
                cfg.default_trade_receive_container =
                    parse_container(&text(container, "default_trade_receive_container")?)?;
            }
            if let Some(screening) = payout_screening {
                cfg.payout_screening =
                    overlay(screening, &cfg.payout_screening, "payout_screening")?;
            }
            if let Some(value) = deterministic_ids {
                cfg.deterministic_ids = flag(value, "deterministic_ids")?;
            }
            cfg.validate().map_err(map_err)?;
            let dyn_clock: Arc<dyn Clock> = clock.clone();
            Ok(Self {
                clock,
                inner: RustMemoryEngine::new(dyn_clock, cfg),
                poisoned: AtomicBool::new(false),
            })
        })
    }

    /// Player operations only.
    fn player(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        guard(|| view(slf.as_any(), "PlayerView"))
    }

    /// Audited admin and LiveOps operations only.
    fn admin(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        guard(|| view(slf.as_any(), "AdminView"))
    }

    /// Background sweeper operations only.
    fn sweeper(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        guard(|| view(slf.as_any(), "MemorySweeperView"))
    }

    /// Forensic read operations only.
    fn debug(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        guard(|| view(slf.as_any(), "DebugView"))
    }

    /// Advances the deterministic `VirtualClock` by `seconds`.
    fn advance_time_secs(
        &self,
        #[pyo3(from_py_with = arg::seconds)] seconds: i64,
    ) -> PyResult<String> {
        guard_engine(&self.poisoned, || {
            Ok({
                advance(&self.clock, seconds)?;
                self.clock.now().to_rfc3339()
            })
        })
    }

    /// Returns the current virtual clock timestamp in RFC3339 UTC format.
    fn now_iso(&self) -> PyResult<String> {
        guard_engine(&self.poisoned, || Ok({ self.clock.now().to_rfc3339() }))
    }

    /// Returns a deterministic SHA-256 fingerprint of the entire economy state.
    fn state_fingerprint(&self) -> PyResult<String> {
        guard_engine(&self.poisoned, || {
            self.inner.state_fingerprint().map_err(map_err)
        })
    }

    /// Runs global conservation-of-mass, lock bijection, and escrow invariant checks.
    fn verify_invariants(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            to_py(py, &self.inner.verify_invariants())
        })
    }

    /// Returns total non-expired spendable currency balance for an account/character.
    #[pyo3(signature = (realm_id, account_id, currency_id, character_id=None))]
    fn spendable_balance(
        &self,
        realm_id: &str,
        account_id: &str,
        currency_id: &str,
        character_id: Option<&str>,
    ) -> PyResult<i64> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let acc = parse_account(account_id)?;
            let ch = parse_opt_char(character_id)?;
            let cur = parse_currency(currency_id)?;
            Ok(self
                .inner
                .spendable_balance(&realm, &acc, ch.as_ref(), &cur))
        })
    }

    /// Reads an item instance by UUID, returning `None` if absent.
    fn get_item(&self, py: Python<'_>, realm_id: &str, instance_id: &str) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let iid = parse_instance(instance_id)?;
            match self.inner.items().get(&iid).filter(|i| i.realm_id == realm) {
                Some(item) => to_py(py, item),
                None => Ok(py.None()),
            }
        })
    }

    /// Reads an auction listing by UUID, returning `None` if absent.
    fn get_auction(&self, py: Python<'_>, realm_id: &str, listing_id: &str) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let lid = parse_listing(listing_id)?;
            match self
                .inner
                .auctions()
                .get(&lid)
                .filter(|l| l.realm_id == realm)
            {
                Some(listing) => to_py(py, listing),
                None => Ok(py.None()),
            }
        })
    }

    /// Audited admin grant of currency into `paid`, `free`, or `promo_expiring` buckets.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (operator_id, reason, realm_id, account_id, currency_id, amount, idempotency_key, bucket="free", character_id=None, expires_at=None))]
    fn grant_currency(
        &mut self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        account_id: &str,
        currency_id: &str,
        #[pyo3(from_py_with = arg::amount)] amount: i64,
        idempotency_key: &str,
        bucket: &str,
        character_id: Option<&str>,
        expires_at: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let acc = parse_account(account_id)?;
            let ch = parse_opt_char(character_id)?;
            let cur = parse_currency(currency_id)?;
            let b = parse_bucket(bucket)?;
            let exp = parse_opt_datetime(expires_at, "expires_at")?;
            let idem = parse_idem(idempotency_key)?;
            let res = self
                .inner
                .admin()
                .grant_currency(&ctx, &realm, &acc, ch, &cur, b, exp, amount, &idem)
                .map_err(map_err)?;
            to_py(py, &res)
        })
    }

    /// Audited admin IAP currency grant linked to an external `provider_tx_id`.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (operator_id, reason, realm_id, provider_tx_id, account_id, currency_id, amount, idempotency_key, bucket="paid", character_id=None, expires_at=None))]
    fn grant_currency_with_provider(
        &mut self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        provider_tx_id: &str,
        account_id: &str,
        currency_id: &str,
        #[pyo3(from_py_with = arg::amount)] amount: i64,
        idempotency_key: &str,
        bucket: &str,
        character_id: Option<&str>,
        expires_at: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let ptx = parse_provider_tx(provider_tx_id)?;
            let acc = parse_account(account_id)?;
            let ch = parse_opt_char(character_id)?;
            let cur = parse_currency(currency_id)?;
            let b = parse_bucket(bucket)?;
            let exp = parse_opt_datetime(expires_at, "expires_at")?;
            let idem = parse_idem(idempotency_key)?;
            let res = self
                .inner
                .admin()
                .grant_currency_with_provider(
                    &ctx, &realm, ptx, &acc, ch, &cur, b, exp, amount, &idem,
                )
                .map_err(map_err)?;
            to_py(py, &res)
        })
    }

    /// Transfers currency between accounts preserving paid/free/promo bucket provenance.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, from_account, to_account, currency_id, amount, idempotency_key, priority="soonest_expiring_first", from_character=None, to_character=None))]
    fn transfer_currency(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        from_account: &str,
        to_account: &str,
        currency_id: &str,
        #[pyo3(from_py_with = arg::amount)] amount: i64,
        idempotency_key: &str,
        priority: &str,
        from_character: Option<&str>,
        to_character: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let from_acc = parse_account(from_account)?;
            let to_acc = parse_account(to_account)?;
            let from_ch = parse_opt_char(from_character)?;
            let to_ch = parse_opt_char(to_character)?;
            let cur = parse_currency(currency_id)?;
            let prio = parse_priority(priority)?;
            let idem = parse_idem(idempotency_key)?;
            let res = self
                .inner
                .player()
                .transfer_currency(
                    &realm, &from_acc, from_ch, &to_acc, to_ch, &cur, amount, prio, &idem,
                )
                .map_err(map_err)?;
            to_py(py, &res)
        })
    }

    /// Audited admin minting of a new item instance.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (operator_id, reason, realm_id, template_id, account_id, container_id, quantity, idempotency_key, binding_policy="unbound", metadata=None, character_id=None))]
    fn mint_item(
        &mut self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        template_id: &str,
        account_id: &str,
        container_id: &str,
        #[pyo3(from_py_with = arg::quantity)] quantity: i64,
        idempotency_key: &str,
        binding_policy: &str,
        metadata: Option<&Bound<'_, PyAny>>,
        character_id: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let tpl = parse_template(template_id)?;
            let acc = parse_account(account_id)?;
            let ch = parse_opt_char(character_id)?;
            let cont = parse_container(container_id)?;
            let bind = parse_binding(binding_policy)?;
            let meta = match metadata {
                Some(obj) => py_to_json(obj, "metadata")?,
                None => json!({}),
            };
            let idem = parse_idem(idempotency_key)?;
            let item = self
                .inner
                .admin()
                .mint_item(
                    &ctx, &realm, tpl, acc, ch, cont, quantity, bind, meta, &idem,
                )
                .map_err(map_err)?;
            to_py(py, &item)
        })
    }

    /// Audited admin burn of `quantity` units from an item stack.
    #[allow(clippy::too_many_arguments)]
    fn burn_item(
        &mut self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        instance_id: &str,
        #[pyo3(from_py_with = arg::quantity)] quantity: i64,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let iid = parse_instance(instance_id)?;
            let idem = parse_idem(idempotency_key)?;
            let rem = self
                .inner
                .admin()
                .burn_item(&ctx, &realm, iid, quantity, &idem)
                .map_err(map_err)?;
            to_py(py, &rem)
        })
    }

    /// Transfers an item instance between accounts/characters/containers.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, actor_account, instance_id, to_account, to_container, idempotency_key, to_character=None, expected_version=None))]
    fn transfer_item(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        instance_id: &str,
        to_account: &str,
        to_container: &str,
        idempotency_key: &str,
        to_character: Option<&str>,
        #[pyo3(from_py_with = arg::expected_version)] expected_version: Option<i64>,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let iid = parse_instance(instance_id)?;
            let to_acc = parse_account(to_account)?;
            let to_ch = parse_opt_char(to_character)?;
            let to_cont = parse_container(to_container)?;
            let idem = parse_idem(idempotency_key)?;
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
            to_py(py, &item)
        })
    }

    /// Lock-free Prepare step returning a TOCTOU-safe transfer token.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, actor_account, instance_id, to_account, to_container, to_character=None))]
    fn prepare_transfer_item(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        instance_id: &str,
        to_account: &str,
        to_container: &str,
        to_character: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let iid = parse_instance(instance_id)?;
            let to_acc = parse_account(to_account)?;
            let to_ch = parse_opt_char(to_character)?;
            let to_cont = parse_container(to_container)?;
            let token = self
                .inner
                .player()
                .prepare_transfer_item(&realm, &actor, iid, &to_acc, to_ch, to_cont)
                .map_err(map_err)?;
            to_py(py, &token)
        })
    }

    /// Commits a prepared item transfer token after verifying optimistic version and TTL.
    fn commit_prepared_transfer(
        &mut self,
        py: Python<'_>,
        token: &Bound<'_, PyAny>,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let tok: PreparedTransferToken = from_py(token, "PreparedTransferToken")?;
            let idem = parse_idem(idempotency_key)?;
            let item = self
                .inner
                .player()
                .commit_prepared_transfer(&tok, &idem)
                .map_err(map_err)?;
            to_py(py, &item)
        })
    }

    /// Splits `split_qty` units out of an existing stack into a new child instance.
    fn split_item(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        instance_id: &str,
        #[pyo3(from_py_with = arg::split_qty)] split_qty: i64,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let iid = parse_instance(instance_id)?;
            let idem = parse_idem(idempotency_key)?;
            let res = self
                .inner
                .player()
                .split_item(&realm, &actor, iid, split_qty, &idem)
                .map_err(map_err)?;
            to_py(py, &res)
        })
    }

    /// Merges `source_id` into `target_id` when template, owner, binding, and metadata match.
    fn merge_items(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        source_id: &str,
        target_id: &str,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let src = parse_instance(source_id)?;
            let dst = parse_instance(target_id)?;
            let idem = parse_idem(idempotency_key)?;
            let res = self
                .inner
                .player()
                .merge_items(&realm, &actor, src, dst, &idem)
                .map_err(map_err)?;
            to_py(py, &res)
        })
    }

    /// Updates JSONB item metadata with optimistic version check and optional partial stack split.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, actor_account, instance_id, expected_version, patch_value, idempotency_key, mode="merge_patch", affect_quantity=None))]
    fn update_metadata(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        instance_id: &str,
        #[pyo3(from_py_with = arg::required_version)] expected_version: i64,
        patch_value: &Bound<'_, PyAny>,
        idempotency_key: &str,
        mode: &str,
        #[pyo3(from_py_with = arg::affect_quantity)] affect_quantity: Option<i64>,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let iid = parse_instance(instance_id)?;
            let patch = parse_metadata_patch(mode, py_to_json(patch_value, "patch_value")?)?;
            let idem = parse_idem(idempotency_key)?;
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
            to_py(py, &item)
        })
    }

    /// Places a custom expiring lock (`mail`, `guild_bank`, or `custom:<tag>`) on an item.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, actor_account, instance_id, lock_kind, lock_ref, idempotency_key, expires_at=None))]
    fn lock_item(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        instance_id: &str,
        lock_kind: &str,
        lock_ref: &str,
        idempotency_key: &str,
        expires_at: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let iid = parse_instance(instance_id)?;
            let kind = parse_lock_kind(lock_kind)?;
            let lref = parse_lock_ref(lock_ref)?;
            let exp = parse_opt_datetime(expires_at, "expires_at")?;
            let idem = parse_idem(idempotency_key)?;
            let item = self
                .inner
                .player()
                .lock_item(&realm, &actor, iid, kind, lref, exp, &idem)
                .map_err(map_err)?;
            to_py(py, &item)
        })
    }

    /// Binds a bind-on-equip item to the character equipping it; call it on equip.
    fn bind_item(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        instance_id: &str,
        character_id: &str,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let iid = parse_instance(instance_id)?;
            let character = parse_char(character_id)?;
            let idem = parse_idem(idempotency_key)?;
            let item = self
                .inner
                .player()
                .bind_item(&realm, &actor, iid, &character, &idem)
                .map_err(map_err)?;
            to_py(py, &item)
        })
    }

    /// Releases a non-trade/non-auction lock when `lock_ref` matches.
    fn unlock_item(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        instance_id: &str,
        lock_ref: &str,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let iid = parse_instance(instance_id)?;
            let lref = parse_lock_ref(lock_ref)?;
            let idem = parse_idem(idempotency_key)?;
            let item = self
                .inner
                .player()
                .unlock_item(&realm, &actor, iid, &lref, &idem)
                .map_err(map_err)?;
            to_py(py, &item)
        })
    }

    /// Admin rescue unlock for non-trade/non-auction stuck locks.
    fn force_unlock_item(
        &mut self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        instance_id: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let iid = parse_instance(instance_id)?;
            let item = self
                .inner
                .admin()
                .force_unlock_item(&ctx, &realm, iid)
                .map_err(map_err)?;
            to_py(py, &item)
        })
    }

    /// Opens an escrow-backed P2P trade session between two players.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, initiator_account, counterparty_account, ttl_secs, idempotency_key, initiator_character=None, counterparty_character=None, initiator_receive_container=None, counterparty_receive_container=None))]
    fn open_trade(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        initiator_account: &str,
        counterparty_account: &str,
        #[pyo3(from_py_with = arg::ttl_secs)] ttl_secs: i64,
        idempotency_key: &str,
        initiator_character: Option<&str>,
        counterparty_character: Option<&str>,
        initiator_receive_container: Option<&str>,
        counterparty_receive_container: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let init_acc = parse_account(initiator_account)?;
            let cp_acc = parse_account(counterparty_account)?;
            let init_ch = parse_opt_char(initiator_character)?;
            let cp_ch = parse_opt_char(counterparty_character)?;
            let ttl = seconds_arg("ttl_secs", ttl_secs)?;
            let idem = parse_idem(idempotency_key)?;
            let trade = if initiator_receive_container.is_some()
                || counterparty_receive_container.is_some()
            {
                let init_cont = parse_container(initiator_receive_container.unwrap_or("backpack"))?;
                let cp_cont =
                    parse_container(counterparty_receive_container.unwrap_or("backpack"))?;
                self.inner
                    .player()
                    .open_trade_with_containers(
                        &realm, &init_acc, init_ch, init_cont, &cp_acc, cp_ch, cp_cont, ttl, &idem,
                    )
                    .map_err(map_err)?
            } else {
                self.inner
                    .player()
                    .open_trade(&realm, &init_acc, init_ch, &cp_acc, cp_ch, ttl, &idem)
                    .map_err(map_err)?
            };
            to_py(py, &trade)
        })
    }

    /// Escrows an item into an open P2P trade (bumps revision and resets confirmations).
    fn add_trade_item(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        trade_id: &str,
        instance_id: &str,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let tid = parse_trade(trade_id)?;
            let iid = parse_instance(instance_id)?;
            let idem = parse_idem(idempotency_key)?;
            let trade = self
                .inner
                .player()
                .add_trade_item(&realm, &actor, tid, iid, &idem)
                .map_err(map_err)?;
            to_py(py, &trade)
        })
    }

    /// Removes an offered item from an open P2P trade.
    fn remove_trade_item(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        trade_id: &str,
        instance_id: &str,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let tid = parse_trade(trade_id)?;
            let iid = parse_instance(instance_id)?;
            let idem = parse_idem(idempotency_key)?;
            let trade = self
                .inner
                .player()
                .remove_trade_item(&realm, &actor, tid, iid, &idem)
                .map_err(map_err)?;
            to_py(py, &trade)
        })
    }

    /// Sets escrowed currency offered by `actor_account` in a P2P trade.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, actor_account, trade_id, currency_id, amount, idempotency_key, priority="soonest_expiring_first"))]
    fn set_trade_currency(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        trade_id: &str,
        currency_id: &str,
        #[pyo3(from_py_with = arg::amount)] amount: i64,
        idempotency_key: &str,
        priority: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let tid = parse_trade(trade_id)?;
            let cur = parse_currency(currency_id)?;
            let prio = parse_priority(priority)?;
            let idem = parse_idem(idempotency_key)?;
            let trade = self
                .inner
                .player()
                .set_trade_currency(&realm, &actor, tid, &cur, amount, prio, &idem)
                .map_err(map_err)?;
            to_py(py, &trade)
        })
    }

    /// Confirms a trade at `expected_revision` (anti-bait-and-switch protection).
    fn confirm_trade(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        trade_id: &str,
        #[pyo3(from_py_with = arg::expected_revision)] expected_revision: i64,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let tid = parse_trade(trade_id)?;
            let idem = parse_idem(idempotency_key)?;
            let trade = self
                .inner
                .player()
                .confirm_trade(&realm, &actor, tid, expected_revision, &idem)
                .map_err(map_err)?;
            to_py(py, &trade)
        })
    }

    /// Atomically commits a mutually confirmed P2P trade at `expected_revision`.
    fn commit_trade(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        trade_id: &str,
        #[pyo3(from_py_with = arg::expected_revision)] expected_revision: i64,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let tid = parse_trade(trade_id)?;
            let idem = parse_idem(idempotency_key)?;
            let trade = self
                .inner
                .player()
                .commit_trade(&realm, &actor, tid, expected_revision, &idem)
                .map_err(map_err)?;
            to_py(py, &trade)
        })
    }

    /// Lock-free Prepare step returning a TOCTOU-safe `PreparedTradeCommitToken`.
    fn prepare_trade_commit(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        trade_id: &str,
        #[pyo3(from_py_with = arg::expected_revision)] expected_revision: i64,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let tid = parse_trade(trade_id)?;
            let tok = self
                .inner
                .player()
                .prepare_trade_commit(&realm, tid, expected_revision)
                .map_err(map_err)?;
            to_py(py, &tok)
        })
    }

    /// Commits a previously prepared trade token after verifying revision, item versions, and TTL.
    fn commit_prepared_trade(
        &mut self,
        py: Python<'_>,
        actor_account: &str,
        token: &Bound<'_, PyAny>,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let actor = parse_account(actor_account)?;
            let tok: PreparedTradeCommitToken = from_py(token, "PreparedTradeCommitToken")?;
            let idem = parse_idem(idempotency_key)?;
            let trade = self
                .inner
                .player()
                .commit_prepared_trade(&actor, &tok, &idem)
                .map_err(map_err)?;
            to_py(py, &trade)
        })
    }

    /// Cancels an open trade, unlocking items and returning escrowed currency buckets intact.
    fn cancel_trade(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        trade_id: &str,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let tid = parse_trade(trade_id)?;
            let idem = parse_idem(idempotency_key)?;
            let trade = self
                .inner
                .player()
                .cancel_trade(&realm, &actor, tid, &idem)
                .map_err(map_err)?;
            to_py(py, &trade)
        })
    }

    /// Atomically executes a multi-stack crafting recipe with catalysts and currency fees.
    fn craft(
        &mut self,
        py: Python<'_>,
        request: &Bound<'_, PyAny>,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let req: CraftRequest = from_py(request, "CraftRequest")?;
            let idem = parse_idem(idempotency_key)?;
            let res = self.inner.player().craft(&req, &idem).map_err(map_err)?;
            to_py(py, &res)
        })
    }

    /// Lock-free Prepare step returning a TOCTOU-safe `PreparedCraftToken`.
    fn prepare_craft(&mut self, py: Python<'_>, request: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let req: CraftRequest = from_py(request, "CraftRequest")?;
            let tok = self.inner.player().prepare_craft(req).map_err(map_err)?;
            to_py(py, &tok)
        })
    }

    /// Commits a previously prepared craft token after verifying item versions and TTL.
    fn commit_prepared_craft(
        &mut self,
        py: Python<'_>,
        token: &Bound<'_, PyAny>,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let tok: PreparedCraftToken = from_py(token, "PreparedCraftToken")?;
            let idem = parse_idem(idempotency_key)?;
            let res = self
                .inner
                .player()
                .commit_prepared_craft(&tok, &idem)
                .map_err(map_err)?;
            to_py(py, &res)
        })
    }

    /// Posts an escrow-backed auction listing with optional buyout, deposit, tax, and soft-close.
    fn create_auction(
        &mut self,
        py: Python<'_>,
        request: &Bound<'_, PyAny>,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let req: PostAuctionRequest = from_py(request, "PostAuctionRequest")?;
            let idem = parse_idem(idempotency_key)?;
            let res = self
                .inner
                .player()
                .create_auction(&req, &idem)
                .map_err(map_err)?;
            to_py(py, &res)
        })
    }

    /// Places a bid on an active auction listing, refunding any outbid bidder atomically.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, listing_id, bidder_account, receive_container, bid_amount, idempotency_key, priority="soonest_expiring_first", bidder_character=None))]
    fn place_bid(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        listing_id: &str,
        bidder_account: &str,
        receive_container: &str,
        #[pyo3(from_py_with = arg::bid_amount)] bid_amount: i64,
        idempotency_key: &str,
        priority: &str,
        bidder_character: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let lid = parse_listing(listing_id)?;
            let bidder = parse_account(bidder_account)?;
            let ch = parse_opt_char(bidder_character)?;
            let cont = parse_container(receive_container)?;
            let prio = parse_priority(priority)?;
            let idem = parse_idem(idempotency_key)?;
            let res = self
                .inner
                .player()
                .place_bid(&realm, lid, &bidder, ch, cont, bid_amount, prio, &idem)
                .map_err(map_err)?;
            to_py(py, &res)
        })
    }

    /// Executes an instant buyout on an active auction listing.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, listing_id, buyer_account, receive_container, idempotency_key, priority="soonest_expiring_first", buyer_character=None))]
    fn buyout_auction(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        listing_id: &str,
        buyer_account: &str,
        receive_container: &str,
        idempotency_key: &str,
        priority: &str,
        buyer_character: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let lid = parse_listing(listing_id)?;
            let buyer = parse_account(buyer_account)?;
            let ch = parse_opt_char(buyer_character)?;
            let cont = parse_container(receive_container)?;
            let prio = parse_priority(priority)?;
            let idem = parse_idem(idempotency_key)?;
            let res = self
                .inner
                .player()
                .buyout_auction(&realm, lid, &buyer, ch, cont, prio, &idem)
                .map_err(map_err)?;
            to_py(py, &res)
        })
    }

    /// Lock-free Prepare step returning a TOCTOU-safe `PreparedAuctionBuyoutToken`.
    #[pyo3(signature = (realm_id, listing_id, buyer_account, receive_container, buyer_character=None))]
    fn prepare_auction_buyout(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        listing_id: &str,
        buyer_account: &str,
        receive_container: &str,
        buyer_character: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let lid = parse_listing(listing_id)?;
            let buyer = parse_account(buyer_account)?;
            let ch = parse_opt_char(buyer_character)?;
            let cont = parse_container(receive_container)?;
            let tok = self
                .inner
                .player()
                .prepare_auction_buyout(&realm, lid, buyer, ch, cont)
                .map_err(map_err)?;
            to_py(py, &tok)
        })
    }

    /// Commits a previously prepared auction buyout token.
    #[pyo3(signature = (token, idempotency_key, priority="soonest_expiring_first"))]
    fn commit_prepared_auction_buyout(
        &mut self,
        py: Python<'_>,
        token: &Bound<'_, PyAny>,
        idempotency_key: &str,
        priority: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let tok: PreparedAuctionBuyoutToken = from_py(token, "PreparedAuctionBuyoutToken")?;
            let prio = parse_priority(priority)?;
            let idem = parse_idem(idempotency_key)?;
            let res = self
                .inner
                .player()
                .commit_prepared_auction_buyout(&tok, prio, &idem)
                .map_err(map_err)?;
            to_py(py, &res)
        })
    }

    /// Cancels an active listing with zero bids.
    fn cancel_auction(
        &mut self,
        py: Python<'_>,
        realm_id: &str,
        listing_id: &str,
        seller_account: &str,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let lid = parse_listing(listing_id)?;
            let seller = parse_account(seller_account)?;
            let idem = parse_idem(idempotency_key)?;
            let res = self
                .inner
                .player()
                .cancel_auction(&realm, lid, &seller, &idem)
                .map_err(map_err)?;
            to_py(py, &res)
        })
    }

    /// Searches active auction listings via the CQRS read projection.
    fn search_auctions(
        &mut self,
        py: Python<'_>,
        filter: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let f: AuctionSearchFilter = search_filter(filter)?;
            let rows = self.inner.player().search_auctions(&f);
            to_py(py, &rows)
        })
    }

    /// Replaces a template's live-patch rule. Every field is written.
    /// To change some fields and keep the rest use `patch_template_rule`.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (operator_id, reason, realm_id, template_id, max_stack_size, binding_policy, retired, frozen))]
    fn set_template_rule(
        &mut self,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        template_id: &str,
        #[pyo3(from_py_with = arg::max_stack_size)] max_stack_size: i64,
        binding_policy: &str,
        retired: bool,
        frozen: bool,
    ) -> PyResult<()> {
        guard_engine(&self.poisoned, || {
            let ctx = parse_admin(operator_id, reason)?;
            let rule = TemplateRule {
                realm_id: parse_realm(realm_id)?,
                template_id: parse_template(template_id)?,
                max_stack_size,
                binding_policy: parse_binding(binding_policy)?,
                retired,
                frozen,
            };
            self.inner
                .admin()
                .set_template_rule(&ctx, rule)
                .map_err(map_err)
        })
    }

    /// Changes only the given fields of a template's rule and returns the stored rule. A
    /// template without a rule needs all four.
    #[pyo3(signature = (operator_id, reason, realm_id, template_id, *, max_stack_size=None, binding_policy=None, retired=None, frozen=None))]
    #[allow(clippy::too_many_arguments)]
    fn patch_template_rule(
        &mut self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        template_id: &str,
        #[pyo3(from_py_with = arg::patch_max_stack_size)] max_stack_size: Option<i64>,
        binding_policy: Option<&str>,
        retired: Option<bool>,
        frozen: Option<bool>,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let template = parse_template(template_id)?;
            let patch = TemplateRulePatch {
                max_stack_size,
                binding_policy: binding_policy.map(parse_binding).transpose()?,
                retired,
                frozen,
            };
            let rule = self
                .inner
                .admin()
                .patch_template_rule(&ctx, &realm, &template, patch)
                .map_err(map_err)?;
            to_py(py, &rule)
        })
    }

    /// Pauses or unpauses P2P trading in a realm.
    fn set_trading_paused(
        &mut self,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        paused: bool,
    ) -> PyResult<()> {
        guard_engine(&self.poisoned, || {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            self.inner.admin().set_trading_paused(&ctx, &realm, paused);
            Ok(())
        })
    }

    /// Pauses or unpauses auction house operations in a realm.
    fn set_auctions_paused(
        &mut self,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        paused: bool,
    ) -> PyResult<()> {
        guard_engine(&self.poisoned, || {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            self.inner.admin().set_auctions_paused(&ctx, &realm, paused);
            Ok(())
        })
    }

    /// Quarantines or unquarantines an account from outbound transfers and trades.
    fn set_account_quarantine(
        &mut self,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        account_id: &str,
        quarantined: bool,
    ) -> PyResult<()> {
        guard_engine(&self.poisoned, || {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let acc = parse_account(account_id)?;
            self.inner
                .admin()
                .set_account_quarantine(&ctx, &realm, &acc, quarantined);
            Ok(())
        })
    }

    /// Places a Delayed Payout Hold on an auction listing until `hold_until` (RFC3339).
    fn set_auction_payout_hold(
        &mut self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        listing_id: &str,
        hold_until: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let lid = parse_listing(listing_id)?;
            let until = parse_datetime(hold_until, "hold_until")?;
            let res = self
                .inner
                .admin()
                .set_auction_payout_hold(&ctx, &realm, lid, until)
                .map_err(map_err)?;
            to_py(py, &res)
        })
    }

    /// Holds a listing's seller payout until at least `hold_until` (RFC3339); never shortens
    /// an existing hold.
    fn extend_auction_payout_hold(
        &mut self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        listing_id: &str,
        hold_until: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let lid = parse_listing(listing_id)?;
            let until = parse_datetime(hold_until, "hold_until")?;
            let res = self
                .inner
                .admin()
                .extend_auction_payout_hold(&ctx, &realm, lid, until)
                .map_err(map_err)?;
            to_py(py, &res)
        })
    }

    /// GDPR-anonymizes an account's external identity without mutating append-only ledger rows.
    fn anonymize_subject(
        &mut self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        account_id: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let acc = parse_account(account_id)?;
            let id = self
                .inner
                .admin()
                .anonymize_subject(&ctx, &realm, &acc)
                .map_err(map_err)?;
            to_py(py, &id)
        })
    }

    /// Executes an audited 3-mode LiveOps rollback (`dry_run`, `strict`, `compensating`).
    #[allow(clippy::too_many_arguments)]
    fn rollback_tx(
        &mut self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        target_tx_id: &str,
        mode: &str,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let tid = parse_tx(target_tx_id)?;
            let m = parse_rollback_mode(mode)?;
            let idem = parse_idem(idempotency_key)?;
            let rep = self
                .inner
                .admin()
                .rollback_tx(&ctx, &realm, tid, m, &idem)
                .map_err(map_err)?;
            to_py(py, &rep)
        })
    }

    /// Executes an audited IAP chargeback clawback by external `provider_tx_id`.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (operator_id, reason, realm_id, provider_tx_id, idempotency_key, auto_quarantine=false))]
    fn execute_chargeback_clawback(
        &mut self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        provider_tx_id: &str,
        idempotency_key: &str,
        auto_quarantine: bool,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let ptx = parse_provider_tx(provider_tx_id)?;
            let idem = parse_idem(idempotency_key)?;
            let res = self
                .inner
                .admin()
                .execute_chargeback_clawback(&ctx, &realm, &ptx, auto_quarantine, &idem)
                .map_err(map_err)?;
            to_py(py, &res)
        })
    }

    /// Sweeps expired P2P trades.
    ///
    /// Returns only the number completed: rows that failed are left out.
    #[pyo3(signature = (batch_size=100))]
    fn sweep_expired_trades(
        &mut self,
        #[pyo3(from_py_with = sized::batch_size)] batch_size: usize,
    ) -> PyResult<usize> {
        guard_engine(&self.poisoned, || {
            self.inner
                .sweeper()
                .sweep_expired_trades(batch_size)
                .map_err(map_err)
        })
    }

    /// Sweeps expired custom item locks.
    fn sweep_expired_locks(&mut self) -> PyResult<usize> {
        guard_engine(&self.poisoned, || {
            Ok({ self.inner.sweeper().sweep_expired_locks() })
        })
    }

    /// Sweeps expired auctions, settling winning bids or returning unsold items.
    ///
    /// Returns only the number completed: rows that failed are left out.
    #[pyo3(signature = (batch_size=100))]
    fn sweep_expired_auctions(
        &mut self,
        #[pyo3(from_py_with = sized::batch_size)] batch_size: usize,
    ) -> PyResult<usize> {
        guard_engine(&self.poisoned, || {
            self.inner
                .sweeper()
                .sweep_expired_auctions(batch_size)
                .map_err(map_err)
        })
    }

    /// Releases auction seller proceeds whose delayed payout holds have matured.
    ///
    /// Returns only the number completed: rows that failed are left out.
    #[pyo3(signature = (batch_size=100))]
    fn sweep_due_auction_payouts(
        &mut self,
        #[pyo3(from_py_with = sized::batch_size)] batch_size: usize,
    ) -> PyResult<usize> {
        guard_engine(&self.poisoned, || {
            self.inner
                .sweeper()
                .sweep_due_auction_payouts(batch_size)
                .map_err(map_err)
        })
    }

    /// Drops expired idempotency records and returns how many.
    fn prune_idempotency_keys(&mut self) -> PyResult<usize> {
        guard_engine(&self.poisoned, || {
            Ok(self.inner.sweeper().prune_idempotency_keys())
        })
    }

    /// Panics inside the engine guard, so the tests can check that it disables the engine.
    #[pyo3(name = "_panic_probe")]
    fn panic_probe(&mut self) -> PyResult<()> {
        guard_engine(&self.poisoned, || panic!("probe"))
    }

    /// Forensic cursor-paginated replay of a P2P trade timeline.
    #[pyo3(signature = (realm_id, trade_id, cursor=None, limit=100))]
    fn debug_trade(
        &self,
        py: Python<'_>,
        realm_id: &str,
        trade_id: &str,
        cursor: Option<&str>,
        #[pyo3(from_py_with = sized::limit)] limit: usize,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let tid = parse_trade(trade_id)?;
            let page = self
                .inner
                .debug()
                .debug_trade(&realm, tid, cursor, limit)
                .map_err(map_err)?;
            to_py(py, &page)
        })
    }

    /// Forensic cursor-paginated replay of an auction listing timeline.
    #[pyo3(signature = (realm_id, listing_id, cursor=None, limit=100))]
    fn debug_listing(
        &self,
        py: Python<'_>,
        realm_id: &str,
        listing_id: &str,
        cursor: Option<&str>,
        #[pyo3(from_py_with = sized::limit)] limit: usize,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let lid = parse_listing(listing_id)?;
            let page = self
                .inner
                .debug()
                .debug_listing(&realm, lid, cursor, limit)
                .map_err(map_err)?;
            to_py(py, &page)
        })
    }

    /// Forensic cursor-paginated lineage tree of an item instance.
    #[pyo3(signature = (realm_id, instance_id, cursor=None, limit=100))]
    fn trace_item(
        &self,
        py: Python<'_>,
        realm_id: &str,
        instance_id: &str,
        cursor: Option<&str>,
        #[pyo3(from_py_with = sized::limit)] limit: usize,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let iid = parse_instance(instance_id)?;
            let page = self
                .inner
                .debug()
                .trace_item(&realm, iid, cursor, limit)
                .map_err(map_err)?;
            to_py(py, &page)
        })
    }

    /// Forensic cursor-paginated chronological timeline for an account (or opaque SubjectId UUID).
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, account_id, from_ts=None, to_ts=None, cursor=None, limit=100))]
    fn debug_player(
        &self,
        py: Python<'_>,
        realm_id: &str,
        account_id: &str,
        from_ts: Option<&str>,
        to_ts: Option<&str>,
        cursor: Option<&str>,
        #[pyo3(from_py_with = sized::limit)] limit: usize,
    ) -> PyResult<Py<PyAny>> {
        guard_engine(&self.poisoned, || {
            let realm = parse_realm(realm_id)?;
            let acc = parse_account(account_id)?;
            let from_dt = parse_opt_datetime(from_ts, "from_ts")?;
            let to_dt = parse_opt_datetime(to_ts, "to_ts")?;
            let page = self
                .inner
                .debug()
                .debug_player(&realm, &acc, from_dt, to_dt, cursor, limit)
                .map_err(map_err)?;
            to_py(py, &page)
        })
    }
}
