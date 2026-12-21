//! PostgreSQL-backed `PgEconomy` and async anti-RMT `RiskEngine` exposed to Python.
//!
//! All PostgreSQL network I/O executes on an embedded Tokio runtime inside `py.detach(...)`
//! so Python's thread state / GIL is always released while waiting on the database.

use crate::convert::{
    from_py, parse_account, parse_admin, parse_binding, parse_bucket, parse_container,
    parse_currency, parse_datetime, parse_flag, parse_idem, parse_instance, parse_listing,
    parse_lock_kind, parse_lock_ref, parse_metadata_patch, parse_opt_char, parse_opt_datetime,
    parse_priority, parse_provider_tx, parse_realm, parse_risk_status, parse_rollback_mode,
    parse_template, parse_trade, parse_tx, py_to_json, to_py,
};
use crate::errors::{InternalEconomyError, map_err};
use chrono::Duration;
use pyo3::prelude::*;
use serde_json::json;
use std::future::Future;
use std::sync::Arc;
use tokio::runtime::{Builder, Runtime};
use trademaster_domain::{
    AuctionSearchFilter, CraftRequest, PostAuctionRequest, PreparedAuctionBuyoutToken,
    PreparedCraftToken, PreparedTradeCommitToken, PreparedTransferToken, Result as DomainResult,
    TemplateId, TemplateRule,
};
use trademaster_pg::{PgConfig, PgEconomy as RustPgEconomy};
use trademaster_risk::{ContextTags, RiskConfig, RiskEngine as RustRiskEngine};

fn build_runtime() -> PyResult<Arc<Runtime>> {
    Builder::new_multi_thread()
        .enable_all()
        .thread_name("trademaster-py-rt")
        .build()
        .map(Arc::new)
        .map_err(|e| InternalEconomyError::new_err(format!("failed to start Tokio runtime: {e}")))
}

fn run_async<T, F, Fut>(py: Python<'_>, rt: &Arc<Runtime>, make_fut: F) -> PyResult<T>
where
    T: Send,
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = DomainResult<T>>,
{
    let rt_cloned = Arc::clone(rt);
    py.detach(move || rt_cloned.block_on(make_fut()))
        .map_err(map_err)
}

/// Production PostgreSQL-backed Trademaster economy engine.
#[pyclass(name = "PgEconomy")]
pub struct PyPgEconomy {
    pub(crate) rt: Arc<Runtime>,
    pub(crate) inner: RustPgEconomy,
}

#[pymethods]
impl PyPgEconomy {
    /// Connects to PostgreSQL using `database_url` and optional schema/pool tuning.
    #[staticmethod]
    #[pyo3(signature = (database_url, schema="ledger", max_connections=16, pgbouncer_transaction_pooling=true))]
    fn connect(
        py: Python<'_>,
        database_url: &str,
        schema: &str,
        max_connections: u32,
        pgbouncer_transaction_pooling: bool,
    ) -> PyResult<Self> {
        let rt = build_runtime()?;
        let mut cfg = PgConfig::with_schema(schema);
        cfg.max_connections = max_connections;
        cfg.pgbouncer_transaction_pooling = pgbouncer_transaction_pooling;
        let url = database_url.to_string();
        let inner = run_async(py, &rt, move || async move {
            RustPgEconomy::connect(&url, cfg).await
        })?;
        Ok(Self { rt, inner })
    }

    /// Returns the configured PostgreSQL schema namespace.
    fn schema(&self) -> String {
        self.inner.config().schema.clone()
    }

    /// Runs embedded idempotent schema migrations and pre-creates weekly partitions.
    fn migrate(&self, py: Python<'_>) -> PyResult<()> {
        let econ = self.inner.clone();
        run_async(py, &self.rt, move || async move { econ.migrate().await })
    }

    /// Runs global conservation-of-mass, lock bijection, and escrow verification under `REPEATABLE READ`.
    fn verify_invariants(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let econ = self.inner.clone();
        let rep = run_async(py, &self.rt, move || async move {
            econ.admin().verify_invariants().await
        })?;
        to_py(py, &rep)
    }

    /// Writes periodic `REPEATABLE READ` balance checkpoints per `(realm, currency)`.
    fn write_balance_checkpoints(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let econ = self.inner.clone();
        let cps = run_async(py, &self.rt, move || async move {
            econ.admin().write_balance_checkpoints().await
        })?;
        to_py(py, &cps)
    }

    /// Returns total non-expired spendable currency balance for an account/character.
    #[pyo3(signature = (realm_id, account_id, currency_id, character_id=None))]
    fn spendable_balance(
        &self,
        py: Python<'_>,
        realm_id: &str,
        account_id: &str,
        currency_id: &str,
        character_id: Option<&str>,
    ) -> PyResult<i64> {
        let realm = parse_realm(realm_id)?;
        let acc = parse_account(account_id)?;
        let ch = parse_opt_char(character_id)?;
        let cur = parse_currency(currency_id)?;
        let econ = self.inner.clone();
        run_async(py, &self.rt, move || async move {
            econ.player()
                .spendable_balance(&realm, &acc, ch.as_ref(), &cur)
                .await
        })
    }

    /// Reads an item instance by UUID, returning `None` if absent.
    fn get_item(&self, py: Python<'_>, realm_id: &str, instance_id: &str) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let iid = parse_instance(instance_id)?;
        let econ = self.inner.clone();
        let item = run_async(py, &self.rt, move || async move {
            econ.player().get_item(&realm, iid).await
        })?;
        to_py(py, &item)
    }

    /// Reads an auction listing by UUID, returning `None` if absent.
    fn get_auction(&self, py: Python<'_>, realm_id: &str, listing_id: &str) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let lid = parse_listing(listing_id)?;
        let econ = self.inner.clone();
        let listing = run_async(py, &self.rt, move || async move {
            econ.player().get_auction(&realm, lid).await
        })?;
        to_py(py, &listing)
    }

    /// Audited admin grant of currency into `paid`, `free`, or `promo_expiring` buckets.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (operator_id, reason, realm_id, account_id, currency_id, amount, idempotency_key, bucket="free", character_id=None, expires_at=None))]
    fn grant_currency(
        &self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        account_id: &str,
        currency_id: &str,
        amount: i64,
        idempotency_key: &str,
        bucket: &str,
        character_id: Option<&str>,
        expires_at: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        let ctx = parse_admin(operator_id, reason)?;
        let realm = parse_realm(realm_id)?;
        let acc = parse_account(account_id)?;
        let ch = parse_opt_char(character_id)?;
        let cur = parse_currency(currency_id)?;
        let b = parse_bucket(bucket)?;
        let exp = parse_opt_datetime(expires_at, "expires_at")?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let res = run_async(py, &self.rt, move || async move {
            econ.admin()
                .grant_currency(&ctx, &realm, &acc, ch.as_ref(), &cur, b, exp, amount, &idem)
                .await
        })?;
        to_py(py, &res)
    }

    /// Audited admin IAP currency grant linked to an external `provider_tx_id`.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (operator_id, reason, realm_id, provider_tx_id, account_id, currency_id, amount, idempotency_key, bucket="paid", character_id=None, expires_at=None))]
    fn grant_currency_with_provider(
        &self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        provider_tx_id: &str,
        account_id: &str,
        currency_id: &str,
        amount: i64,
        idempotency_key: &str,
        bucket: &str,
        character_id: Option<&str>,
        expires_at: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        let ctx = parse_admin(operator_id, reason)?;
        let realm = parse_realm(realm_id)?;
        let ptx = parse_provider_tx(provider_tx_id)?;
        let acc = parse_account(account_id)?;
        let ch = parse_opt_char(character_id)?;
        let cur = parse_currency(currency_id)?;
        let b = parse_bucket(bucket)?;
        let exp = parse_opt_datetime(expires_at, "expires_at")?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let res = run_async(py, &self.rt, move || async move {
            econ.admin()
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
        })?;
        to_py(py, &res)
    }

    /// Transfers currency between accounts preserving paid/free/promo bucket provenance.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, from_account, to_account, currency_id, amount, idempotency_key, priority="soonest_expiring_first", from_character=None, to_character=None))]
    fn transfer_currency(
        &self,
        py: Python<'_>,
        realm_id: &str,
        from_account: &str,
        to_account: &str,
        currency_id: &str,
        amount: i64,
        idempotency_key: &str,
        priority: &str,
        from_character: Option<&str>,
        to_character: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let from_acc = parse_account(from_account)?;
        let to_acc = parse_account(to_account)?;
        let from_ch = parse_opt_char(from_character)?;
        let to_ch = parse_opt_char(to_character)?;
        let cur = parse_currency(currency_id)?;
        let prio = parse_priority(priority)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let res = run_async(py, &self.rt, move || async move {
            econ.player()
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
        })?;
        to_py(py, &res)
    }

    /// Audited admin minting of a new item instance.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (operator_id, reason, realm_id, template_id, account_id, container_id, quantity, idempotency_key, binding_policy="unbound", metadata=None, character_id=None))]
    fn mint_item(
        &self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        template_id: &str,
        account_id: &str,
        container_id: &str,
        quantity: i64,
        idempotency_key: &str,
        binding_policy: &str,
        metadata: Option<&Bound<'_, PyAny>>,
        character_id: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        let ctx = parse_admin(operator_id, reason)?;
        let realm = parse_realm(realm_id)?;
        let tpl = parse_template(template_id)?;
        let acc = parse_account(account_id)?;
        let ch = parse_opt_char(character_id)?;
        let cont = parse_container(container_id)?;
        let bind = parse_binding(binding_policy)?;
        let meta = match metadata {
            Some(obj) => py_to_json(obj)?,
            None => json!({}),
        };
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let item = run_async(py, &self.rt, move || async move {
            econ.admin()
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
        })?;
        to_py(py, &item)
    }

    /// Audited admin burn of `quantity` units from an item stack.
    #[allow(clippy::too_many_arguments)]
    fn burn_item(
        &self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        instance_id: &str,
        quantity: i64,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        let ctx = parse_admin(operator_id, reason)?;
        let realm = parse_realm(realm_id)?;
        let iid = parse_instance(instance_id)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let rem = run_async(py, &self.rt, move || async move {
            econ.admin()
                .burn_item(&ctx, &realm, iid, quantity, &idem)
                .await
        })?;
        to_py(py, &rem)
    }

    /// Transfers an item instance between accounts/characters/containers.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, actor_account, instance_id, to_account, to_container, idempotency_key, to_character=None, expected_version=None))]
    fn transfer_item(
        &self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        instance_id: &str,
        to_account: &str,
        to_container: &str,
        idempotency_key: &str,
        to_character: Option<&str>,
        expected_version: Option<i64>,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let actor = parse_account(actor_account)?;
        let iid = parse_instance(instance_id)?;
        let to_acc = parse_account(to_account)?;
        let to_ch = parse_opt_char(to_character)?;
        let to_cont = parse_container(to_container)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let item = run_async(py, &self.rt, move || async move {
            econ.player()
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
        })?;
        to_py(py, &item)
    }

    /// Lock-free Prepare step returning a TOCTOU-safe transfer token.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, actor_account, instance_id, to_account, to_container, to_character=None))]
    fn prepare_transfer_item(
        &self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        instance_id: &str,
        to_account: &str,
        to_container: &str,
        to_character: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let actor = parse_account(actor_account)?;
        let iid = parse_instance(instance_id)?;
        let to_acc = parse_account(to_account)?;
        let to_ch = parse_opt_char(to_character)?;
        let to_cont = parse_container(to_container)?;
        let econ = self.inner.clone();
        let tok = run_async(py, &self.rt, move || async move {
            econ.player()
                .prepare_transfer_item(&realm, &actor, iid, &to_acc, to_ch.as_ref(), &to_cont)
                .await
        })?;
        to_py(py, &tok)
    }

    /// Commits a prepared item transfer token after verifying optimistic version and TTL.
    fn commit_prepared_transfer(
        &self,
        py: Python<'_>,
        token: &Bound<'_, PyAny>,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        let tok: PreparedTransferToken = from_py(token, "PreparedTransferToken")?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let item = run_async(py, &self.rt, move || async move {
            econ.player().commit_prepared_transfer(&tok, &idem).await
        })?;
        to_py(py, &item)
    }

    /// Splits `split_qty` units out of an existing stack into a new child instance.
    fn split_item(
        &self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        instance_id: &str,
        split_qty: i64,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let actor = parse_account(actor_account)?;
        let iid = parse_instance(instance_id)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let res = run_async(py, &self.rt, move || async move {
            econ.player()
                .split_item(&realm, &actor, iid, split_qty, &idem)
                .await
        })?;
        to_py(py, &res)
    }

    /// Merges `source_id` into `target_id` when template, owner, binding, and metadata match.
    fn merge_items(
        &self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        source_id: &str,
        target_id: &str,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let actor = parse_account(actor_account)?;
        let src = parse_instance(source_id)?;
        let dst = parse_instance(target_id)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let res = run_async(py, &self.rt, move || async move {
            econ.player()
                .merge_items(&realm, &actor, src, dst, &idem)
                .await
        })?;
        to_py(py, &res)
    }

    /// Updates JSONB item metadata with optimistic version check and optional partial stack split.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, actor_account, instance_id, expected_version, patch_value, idempotency_key, mode="merge_patch", affect_quantity=None))]
    fn update_metadata(
        &self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        instance_id: &str,
        expected_version: i64,
        patch_value: &Bound<'_, PyAny>,
        idempotency_key: &str,
        mode: &str,
        affect_quantity: Option<i64>,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let actor = parse_account(actor_account)?;
        let iid = parse_instance(instance_id)?;
        let patch = parse_metadata_patch(mode, py_to_json(patch_value)?)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let item = run_async(py, &self.rt, move || async move {
            econ.player()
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
        })?;
        to_py(py, &item)
    }

    /// Places a custom expiring lock (`mail`, `guild_bank`, or `custom:<tag>`) on an item.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, actor_account, instance_id, lock_kind, lock_ref, idempotency_key, expires_at=None))]
    fn lock_item(
        &self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        instance_id: &str,
        lock_kind: &str,
        lock_ref: &str,
        idempotency_key: &str,
        expires_at: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let actor = parse_account(actor_account)?;
        let iid = parse_instance(instance_id)?;
        let kind = parse_lock_kind(lock_kind)?;
        let lref = parse_lock_ref(lock_ref)?;
        let exp = parse_opt_datetime(expires_at, "expires_at")?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let item = run_async(py, &self.rt, move || async move {
            econ.player()
                .lock_item(&realm, &actor, iid, kind, &lref, exp, &idem)
                .await
        })?;
        to_py(py, &item)
    }

    /// Releases a non-trade/non-auction lock when `lock_ref` matches.
    fn unlock_item(
        &self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        instance_id: &str,
        lock_ref: &str,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let actor = parse_account(actor_account)?;
        let iid = parse_instance(instance_id)?;
        let lref = parse_lock_ref(lock_ref)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let item = run_async(py, &self.rt, move || async move {
            econ.player()
                .unlock_item(&realm, &actor, iid, &lref, &idem)
                .await
        })?;
        to_py(py, &item)
    }

    /// Admin rescue unlock for non-trade/non-auction stuck locks.
    fn force_unlock_item(
        &self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        instance_id: &str,
    ) -> PyResult<Py<PyAny>> {
        let ctx = parse_admin(operator_id, reason)?;
        let realm = parse_realm(realm_id)?;
        let iid = parse_instance(instance_id)?;
        let econ = self.inner.clone();
        let item = run_async(py, &self.rt, move || async move {
            econ.admin().force_unlock_item(&ctx, &realm, iid).await
        })?;
        to_py(py, &item)
    }

    /// Opens an escrow-backed P2P trade session between two players.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, initiator_account, counterparty_account, ttl_secs, idempotency_key, initiator_character=None, counterparty_character=None, initiator_receive_container=None, counterparty_receive_container=None))]
    fn open_trade(
        &self,
        py: Python<'_>,
        realm_id: &str,
        initiator_account: &str,
        counterparty_account: &str,
        ttl_secs: i64,
        idempotency_key: &str,
        initiator_character: Option<&str>,
        counterparty_character: Option<&str>,
        initiator_receive_container: Option<&str>,
        counterparty_receive_container: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let init_acc = parse_account(initiator_account)?;
        let cp_acc = parse_account(counterparty_account)?;
        let init_ch = parse_opt_char(initiator_character)?;
        let cp_ch = parse_opt_char(counterparty_character)?;
        let init_cont = initiator_receive_container
            .map(parse_container)
            .transpose()?;
        let cp_cont = counterparty_receive_container
            .map(parse_container)
            .transpose()?;
        let ttl = Duration::seconds(ttl_secs);
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let trade = run_async(py, &self.rt, move || async move {
            if init_cont.is_some() || cp_cont.is_some() {
                let ic = match init_cont {
                    Some(c) => c,
                    None => trademaster_domain::ContainerId::new("backpack")?,
                };
                let cc = match cp_cont {
                    Some(c) => c,
                    None => trademaster_domain::ContainerId::new("backpack")?,
                };
                econ.player()
                    .open_trade_with_containers(
                        &realm,
                        &init_acc,
                        init_ch.as_ref(),
                        &ic,
                        &cp_acc,
                        cp_ch.as_ref(),
                        &cc,
                        ttl,
                        &idem,
                    )
                    .await
            } else {
                econ.player()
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
            }
        })?;
        to_py(py, &trade)
    }

    /// Escrows an item into an open P2P trade.
    fn add_trade_item(
        &self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        trade_id: &str,
        instance_id: &str,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let actor = parse_account(actor_account)?;
        let tid = parse_trade(trade_id)?;
        let iid = parse_instance(instance_id)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let trade = run_async(py, &self.rt, move || async move {
            econ.player()
                .add_trade_item(&realm, &actor, tid, iid, &idem)
                .await
        })?;
        to_py(py, &trade)
    }

    /// Removes an offered item from an open P2P trade.
    fn remove_trade_item(
        &self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        trade_id: &str,
        instance_id: &str,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let actor = parse_account(actor_account)?;
        let tid = parse_trade(trade_id)?;
        let iid = parse_instance(instance_id)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let trade = run_async(py, &self.rt, move || async move {
            econ.player()
                .remove_trade_item(&realm, &actor, tid, iid, &idem)
                .await
        })?;
        to_py(py, &trade)
    }

    /// Sets escrowed currency offered by `actor_account` in a P2P trade.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, actor_account, trade_id, currency_id, amount, idempotency_key, priority="soonest_expiring_first"))]
    fn set_trade_currency(
        &self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        trade_id: &str,
        currency_id: &str,
        amount: i64,
        idempotency_key: &str,
        priority: &str,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let actor = parse_account(actor_account)?;
        let tid = parse_trade(trade_id)?;
        let cur = parse_currency(currency_id)?;
        let prio = parse_priority(priority)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let trade = run_async(py, &self.rt, move || async move {
            econ.player()
                .set_trade_currency(&realm, &actor, tid, &cur, amount, prio, &idem)
                .await
        })?;
        to_py(py, &trade)
    }

    /// Confirms a trade at `expected_revision`.
    fn confirm_trade(
        &self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        trade_id: &str,
        expected_revision: i64,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let actor = parse_account(actor_account)?;
        let tid = parse_trade(trade_id)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let trade = run_async(py, &self.rt, move || async move {
            econ.player()
                .confirm_trade(&realm, &actor, tid, expected_revision, &idem)
                .await
        })?;
        to_py(py, &trade)
    }

    /// Atomically commits a mutually confirmed P2P trade at `expected_revision`.
    fn commit_trade(
        &self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        trade_id: &str,
        expected_revision: i64,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let actor = parse_account(actor_account)?;
        let tid = parse_trade(trade_id)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let trade = run_async(py, &self.rt, move || async move {
            econ.player()
                .commit_trade(&realm, &actor, tid, expected_revision, &idem)
                .await
        })?;
        to_py(py, &trade)
    }

    /// Lock-free Prepare step returning a TOCTOU-safe `PreparedTradeCommitToken`.
    fn prepare_trade_commit(
        &self,
        py: Python<'_>,
        realm_id: &str,
        trade_id: &str,
        expected_revision: i64,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let tid = parse_trade(trade_id)?;
        let econ = self.inner.clone();
        let tok = run_async(py, &self.rt, move || async move {
            econ.player()
                .prepare_trade_commit(&realm, tid, expected_revision)
                .await
        })?;
        to_py(py, &tok)
    }

    /// Commits a previously prepared trade token after verifying revision, item versions, and TTL.
    fn commit_prepared_trade(
        &self,
        py: Python<'_>,
        actor_account: &str,
        token: &Bound<'_, PyAny>,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        let actor = parse_account(actor_account)?;
        let tok: PreparedTradeCommitToken = from_py(token, "PreparedTradeCommitToken")?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let trade = run_async(py, &self.rt, move || async move {
            econ.player()
                .commit_prepared_trade(&actor, &tok, &idem)
                .await
        })?;
        to_py(py, &trade)
    }

    /// Cancels an open P2P trade session.
    fn cancel_trade(
        &self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        trade_id: &str,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let actor = parse_account(actor_account)?;
        let tid = parse_trade(trade_id)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let trade = run_async(py, &self.rt, move || async move {
            econ.player().cancel_trade(&realm, &actor, tid, &idem).await
        })?;
        to_py(py, &trade)
    }

    /// Atomically executes a multi-stack crafting recipe with catalysts and currency fees.
    fn craft(
        &self,
        py: Python<'_>,
        request: &Bound<'_, PyAny>,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        let req: CraftRequest = from_py(request, "CraftRequest")?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let res = run_async(py, &self.rt, move || async move {
            econ.player().craft(&req, &idem).await
        })?;
        to_py(py, &res)
    }

    /// Lock-free Prepare step returning a TOCTOU-safe `PreparedCraftToken`.
    fn prepare_craft(&self, py: Python<'_>, request: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let req: CraftRequest = from_py(request, "CraftRequest")?;
        let econ = self.inner.clone();
        let tok = run_async(py, &self.rt, move || async move {
            econ.player().prepare_craft(req).await
        })?;
        to_py(py, &tok)
    }

    /// Commits a previously prepared craft token after verifying item versions and TTL.
    fn commit_prepared_craft(
        &self,
        py: Python<'_>,
        token: &Bound<'_, PyAny>,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        let tok: PreparedCraftToken = from_py(token, "PreparedCraftToken")?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let res = run_async(py, &self.rt, move || async move {
            econ.player().commit_prepared_craft(&tok, &idem).await
        })?;
        to_py(py, &res)
    }

    /// Posts an escrow-backed auction listing.
    fn create_auction(
        &self,
        py: Python<'_>,
        request: &Bound<'_, PyAny>,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        let req: PostAuctionRequest = from_py(request, "PostAuctionRequest")?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let res = run_async(py, &self.rt, move || async move {
            econ.player().create_auction(&req, &idem).await
        })?;
        to_py(py, &res)
    }

    /// Places a bid on an active auction listing, refunding any outbid bidder atomically.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, listing_id, bidder_account, receive_container, bid_amount, idempotency_key, priority="soonest_expiring_first", bidder_character=None))]
    fn place_bid(
        &self,
        py: Python<'_>,
        realm_id: &str,
        listing_id: &str,
        bidder_account: &str,
        receive_container: &str,
        bid_amount: i64,
        idempotency_key: &str,
        priority: &str,
        bidder_character: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let lid = parse_listing(listing_id)?;
        let bidder = parse_account(bidder_account)?;
        let ch = parse_opt_char(bidder_character)?;
        let cont = parse_container(receive_container)?;
        let prio = parse_priority(priority)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let res = run_async(py, &self.rt, move || async move {
            econ.player()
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
        })?;
        to_py(py, &res)
    }

    /// Executes an instant buyout on an active auction listing.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (realm_id, listing_id, buyer_account, receive_container, idempotency_key, priority="soonest_expiring_first", buyer_character=None))]
    fn buyout_auction(
        &self,
        py: Python<'_>,
        realm_id: &str,
        listing_id: &str,
        buyer_account: &str,
        receive_container: &str,
        idempotency_key: &str,
        priority: &str,
        buyer_character: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let lid = parse_listing(listing_id)?;
        let buyer = parse_account(buyer_account)?;
        let ch = parse_opt_char(buyer_character)?;
        let cont = parse_container(receive_container)?;
        let prio = parse_priority(priority)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let res = run_async(py, &self.rt, move || async move {
            econ.player()
                .buyout_auction(&realm, lid, &buyer, ch.as_ref(), &cont, prio, &idem)
                .await
        })?;
        to_py(py, &res)
    }

    /// Lock-free Prepare step returning a TOCTOU-safe `PreparedAuctionBuyoutToken`.
    #[pyo3(signature = (realm_id, listing_id, buyer_account, receive_container, buyer_character=None))]
    fn prepare_auction_buyout(
        &self,
        py: Python<'_>,
        realm_id: &str,
        listing_id: &str,
        buyer_account: &str,
        receive_container: &str,
        buyer_character: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let lid = parse_listing(listing_id)?;
        let buyer = parse_account(buyer_account)?;
        let ch = parse_opt_char(buyer_character)?;
        let cont = parse_container(receive_container)?;
        let econ = self.inner.clone();
        let tok = run_async(py, &self.rt, move || async move {
            econ.player()
                .prepare_auction_buyout(&realm, lid, buyer, ch, cont)
                .await
        })?;
        to_py(py, &tok)
    }

    /// Commits a previously prepared auction buyout token.
    #[pyo3(signature = (token, idempotency_key, priority="soonest_expiring_first"))]
    fn commit_prepared_auction_buyout(
        &self,
        py: Python<'_>,
        token: &Bound<'_, PyAny>,
        idempotency_key: &str,
        priority: &str,
    ) -> PyResult<Py<PyAny>> {
        let tok: PreparedAuctionBuyoutToken = from_py(token, "PreparedAuctionBuyoutToken")?;
        let prio = parse_priority(priority)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let res = run_async(py, &self.rt, move || async move {
            econ.player()
                .commit_prepared_auction_buyout(&tok, prio, &idem)
                .await
        })?;
        to_py(py, &res)
    }

    /// Cancels an active listing with zero bids.
    fn cancel_auction(
        &self,
        py: Python<'_>,
        realm_id: &str,
        listing_id: &str,
        seller_account: &str,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let lid = parse_listing(listing_id)?;
        let seller = parse_account(seller_account)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let res = run_async(py, &self.rt, move || async move {
            econ.player()
                .cancel_auction(&realm, lid, &seller, &idem)
                .await
        })?;
        to_py(py, &res)
    }

    /// Queries the CQRS `auction_search_projection` without locking hot auction rows.
    fn search_auctions(&self, py: Python<'_>, filter: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let f: AuctionSearchFilter = from_py(filter, "AuctionSearchFilter")?;
        let econ = self.inner.clone();
        let rows = run_async(py, &self.rt, move || async move {
            econ.player().search_auctions(&f).await
        })?;
        to_py(py, &rows)
    }

    /// Sets or updates a live-patch template grandfathering rule.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (operator_id, reason, realm_id, template_id, max_stack_size=999, binding_policy="unbound", retired=false, frozen=false))]
    fn set_template_rule(
        &self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        template_id: &str,
        max_stack_size: i64,
        binding_policy: &str,
        retired: bool,
        frozen: bool,
    ) -> PyResult<()> {
        let ctx = parse_admin(operator_id, reason)?;
        let rule = TemplateRule {
            realm_id: parse_realm(realm_id)?,
            template_id: parse_template(template_id)?,
            max_stack_size,
            binding_policy: parse_binding(binding_policy)?,
            retired,
            frozen,
        };
        let econ = self.inner.clone();
        run_async(py, &self.rt, move || async move {
            econ.admin().set_template_rule(&ctx, &rule).await
        })
    }

    /// Pauses or unpauses P2P trading in a realm.
    fn set_trading_paused(
        &self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        paused: bool,
    ) -> PyResult<()> {
        let ctx = parse_admin(operator_id, reason)?;
        let realm = parse_realm(realm_id)?;
        let econ = self.inner.clone();
        run_async(py, &self.rt, move || async move {
            econ.admin().set_trading_paused(&ctx, &realm, paused).await
        })
    }

    /// Pauses or unpauses auction house operations in a realm.
    fn set_auctions_paused(
        &self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        paused: bool,
    ) -> PyResult<()> {
        let ctx = parse_admin(operator_id, reason)?;
        let realm = parse_realm(realm_id)?;
        let econ = self.inner.clone();
        run_async(py, &self.rt, move || async move {
            econ.admin().set_auctions_paused(&ctx, &realm, paused).await
        })
    }

    /// Quarantines or unquarantines an account.
    fn set_account_quarantine(
        &self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        account_id: &str,
        quarantined: bool,
    ) -> PyResult<()> {
        let ctx = parse_admin(operator_id, reason)?;
        let realm = parse_realm(realm_id)?;
        let acc = parse_account(account_id)?;
        let econ = self.inner.clone();
        run_async(py, &self.rt, move || async move {
            econ.admin()
                .set_account_quarantine(&ctx, &realm, &acc, quarantined)
                .await
        })
    }

    /// Places a Delayed Payout Hold on an auction listing until `hold_until` (RFC3339).
    fn set_auction_payout_hold(
        &self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        listing_id: &str,
        hold_until: &str,
    ) -> PyResult<Py<PyAny>> {
        let ctx = parse_admin(operator_id, reason)?;
        let realm = parse_realm(realm_id)?;
        let lid = parse_listing(listing_id)?;
        let until = parse_datetime(hold_until, "hold_until")?;
        let econ = self.inner.clone();
        let res = run_async(py, &self.rt, move || async move {
            econ.admin()
                .set_auction_payout_hold(&ctx, &realm, lid, until)
                .await
        })?;
        to_py(py, &res)
    }

    /// GDPR-anonymizes an account's external identity without mutating append-only ledger rows.
    fn anonymize_subject(
        &self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        account_id: &str,
    ) -> PyResult<Py<PyAny>> {
        let ctx = parse_admin(operator_id, reason)?;
        let realm = parse_realm(realm_id)?;
        let acc = parse_account(account_id)?;
        let econ = self.inner.clone();
        let id = run_async(py, &self.rt, move || async move {
            econ.admin().anonymize_subject(&ctx, &realm, &acc).await
        })?;
        to_py(py, &id)
    }

    /// Executes an audited 3-mode LiveOps rollback (`dry_run`, `strict`, `compensating`).
    #[allow(clippy::too_many_arguments)]
    fn rollback_tx(
        &self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        target_tx_id: &str,
        mode: &str,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        let ctx = parse_admin(operator_id, reason)?;
        let realm = parse_realm(realm_id)?;
        let tid = parse_tx(target_tx_id)?;
        let m = parse_rollback_mode(mode)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let rep = run_async(py, &self.rt, move || async move {
            econ.admin().rollback_tx(&ctx, &realm, tid, m, &idem).await
        })?;
        to_py(py, &rep)
    }

    /// Executes an audited IAP chargeback clawback by external `provider_tx_id`.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (operator_id, reason, realm_id, provider_tx_id, idempotency_key, auto_quarantine=false))]
    fn execute_chargeback_clawback(
        &self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        provider_tx_id: &str,
        idempotency_key: &str,
        auto_quarantine: bool,
    ) -> PyResult<Py<PyAny>> {
        let ctx = parse_admin(operator_id, reason)?;
        let realm = parse_realm(realm_id)?;
        let ptx = parse_provider_tx(provider_tx_id)?;
        let idem = parse_idem(idempotency_key)?;
        let econ = self.inner.clone();
        let res = run_async(py, &self.rt, move || async move {
            econ.admin()
                .execute_chargeback_clawback(&ctx, &realm, &ptx, auto_quarantine, &idem)
                .await
        })?;
        to_py(py, &res)
    }

    /// Patch-day hook clearing stale market baselines and opening a discovery window.
    #[pyo3(signature = (operator_id, reason, realm_id, template_ids, discovery_hours=24))]
    fn reset_market_baseline(
        &self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        template_ids: Vec<String>,
        discovery_hours: i64,
    ) -> PyResult<u64> {
        let ctx = parse_admin(operator_id, reason)?;
        let realm = parse_realm(realm_id)?;
        let tpls: Vec<TemplateId> = template_ids
            .iter()
            .map(|s| parse_template(s))
            .collect::<PyResult<_>>()?;
        let econ = self.inner.clone();
        run_async(py, &self.rt, move || async move {
            econ.admin()
                .reset_market_baseline(&ctx, &realm, &tpls, Duration::hours(discovery_hours))
                .await
        })
    }

    /// Sweeps expired P2P trades (`FOR UPDATE SKIP LOCKED`).
    #[pyo3(signature = (batch_size=100))]
    fn sweep_expired_trades(&self, py: Python<'_>, batch_size: i64) -> PyResult<usize> {
        let econ = self.inner.clone();
        run_async(py, &self.rt, move || async move {
            econ.sweeper().sweep_expired_trades(batch_size).await
        })
    }

    /// Sweeps expired custom item locks.
    #[pyo3(signature = (batch_size=100))]
    fn sweep_expired_locks(&self, py: Python<'_>, batch_size: i64) -> PyResult<u64> {
        let econ = self.inner.clone();
        run_async(py, &self.rt, move || async move {
            econ.sweeper().sweep_expired_locks(batch_size).await
        })
    }

    /// Sweeps expired auctions, settling winning bids or returning unsold items.
    #[pyo3(signature = (batch_size=100))]
    fn sweep_expired_auctions(&self, py: Python<'_>, batch_size: i64) -> PyResult<usize> {
        let econ = self.inner.clone();
        run_async(py, &self.rt, move || async move {
            econ.sweeper().sweep_expired_auctions(batch_size).await
        })
    }

    /// Releases auction seller proceeds whose delayed payout holds have matured.
    #[pyo3(signature = (batch_size=100))]
    fn sweep_due_auction_payouts(&self, py: Python<'_>, batch_size: i64) -> PyResult<usize> {
        let econ = self.inner.clone();
        run_async(py, &self.rt, move || async move {
            econ.sweeper().sweep_due_auction_payouts(batch_size).await
        })
    }

    /// Runs advisory-locked singleton maintenance (weekly partition pre-creation & idempotency pruning).
    fn maintain_singleton(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let econ = self.inner.clone();
        let rep = run_async(py, &self.rt, move || async move {
            econ.sweeper().maintain_singleton().await
        })?;
        to_py(py, &rep)
    }

    /// Detaches weekly partitions older than `retention_days` for zero-vacuum Parquet/S3 archival.
    #[pyo3(signature = (retention_days=90))]
    fn detach_expired_partitions(
        &self,
        py: Python<'_>,
        retention_days: i64,
    ) -> PyResult<Vec<String>> {
        let econ = self.inner.clone();
        run_async(py, &self.rt, move || async move {
            econ.sweeper()
                .detach_expired_partitions(retention_days)
                .await
        })
    }

    /// Forensic cursor-paginated replay of a P2P trade timeline.
    #[pyo3(signature = (realm_id, trade_id, cursor=None, limit=100))]
    fn debug_trade(
        &self,
        py: Python<'_>,
        realm_id: &str,
        trade_id: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let tid = parse_trade(trade_id)?;
        let cur_opt = cursor.map(ToOwned::to_owned);
        let econ = self.inner.clone();
        let page = run_async(py, &self.rt, move || async move {
            econ.debug()
                .debug_trade(&realm, tid, cur_opt.as_deref(), limit)
                .await
        })?;
        to_py(py, &page)
    }

    /// Forensic cursor-paginated replay of an auction listing timeline.
    #[pyo3(signature = (realm_id, listing_id, cursor=None, limit=100))]
    fn debug_listing(
        &self,
        py: Python<'_>,
        realm_id: &str,
        listing_id: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let lid = parse_listing(listing_id)?;
        let cur_opt = cursor.map(ToOwned::to_owned);
        let econ = self.inner.clone();
        let page = run_async(py, &self.rt, move || async move {
            econ.debug()
                .debug_listing(&realm, lid, cur_opt.as_deref(), limit)
                .await
        })?;
        to_py(py, &page)
    }

    /// Forensic cursor-paginated lineage tree of an item instance.
    #[pyo3(signature = (realm_id, instance_id, cursor=None, limit=100))]
    fn trace_item(
        &self,
        py: Python<'_>,
        realm_id: &str,
        instance_id: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let iid = parse_instance(instance_id)?;
        let cur_opt = cursor.map(ToOwned::to_owned);
        let econ = self.inner.clone();
        let page = run_async(py, &self.rt, move || async move {
            econ.debug()
                .trace_item(&realm, iid, cur_opt.as_deref(), limit)
                .await
        })?;
        to_py(py, &page)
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
        limit: usize,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let acc = parse_account(account_id)?;
        let from_dt = parse_opt_datetime(from_ts, "from_ts")?;
        let to_dt = parse_opt_datetime(to_ts, "to_ts")?;
        let cur_opt = cursor.map(ToOwned::to_owned);
        let econ = self.inner.clone();
        let page = run_async(py, &self.rt, move || async move {
            econ.debug()
                .debug_player(&realm, &acc, from_dt, to_dt, cur_opt.as_deref(), limit)
                .await
        })?;
        to_py(py, &page)
    }
}

/// Async anti-RMT & gold-laundering risk engine consuming `outbox_events` off the hot path.
#[pyclass(name = "RiskEngine")]
pub struct PyRiskEngine {
    rt: Arc<Runtime>,
    inner: RustRiskEngine,
}

#[pymethods]
impl PyRiskEngine {
    /// Creates a `RiskEngine` attached to an existing `PgEconomy` connection pool.
    #[new]
    #[pyo3(signature = (economy, config=None))]
    fn new(economy: &PyPgEconomy, config: Option<&Bound<'_, PyAny>>) -> PyResult<Self> {
        let cfg = match config {
            Some(obj) => from_py::<RiskConfig>(obj, "RiskConfig")?,
            None => RiskConfig::default(),
        };
        Ok(Self {
            rt: Arc::clone(&economy.rt),
            inner: RustRiskEngine::new(economy.inner.clone(), cfg),
        })
    }

    /// Recomputes 10% trimmed-median rolling market baselines under an advisory lock.
    fn refresh_baselines(&self, py: Python<'_>) -> PyResult<usize> {
        let risk = self.inner.clone();
        run_async(py, &self.rt, move || async move {
            risk.refresh_baselines().await
        })
    }

    /// Looks up a computed market price baseline for `(realm, template, bucket, currency)`.
    #[pyo3(signature = (realm_id, template_id, currency_id, valuation_bucket="default"))]
    fn get_baseline(
        &self,
        py: Python<'_>,
        realm_id: &str,
        template_id: &str,
        currency_id: &str,
        valuation_bucket: &str,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let tpl = parse_template(template_id)?;
        let cur = parse_currency(currency_id)?;
        let bucket = valuation_bucket.to_string();
        let risk = self.inner.clone();
        let base = run_async(py, &self.rt, move || async move {
            risk.get_baseline(&realm, &tpl, &bucket, &cur).await
        })?;
        to_py(py, &base)
    }

    /// Consumes new outbox events for `consumer_id`, evaluates all 7 RMT rules (optionally
    /// applying `context_tags` dampeners/multipliers), and emits risk flags.
    #[pyo3(signature = (consumer_id="default", batch_size=200, context_tags=None))]
    fn poll_outbox(
        &self,
        py: Python<'_>,
        consumer_id: &str,
        batch_size: i64,
        context_tags: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let cid = consumer_id.to_string();
        let ctx_tags: ContextTags = match context_tags {
            Some(obj) => from_py(obj, "ContextTags")?,
            None => ContextTags::default(),
        };
        let risk = self.inner.clone();
        let flags = run_async(py, &self.rt, move || async move {
            risk.poll_outbox_with_context(&cid, batch_size, |_, _| ctx_tags.clone())
                .await
        })?;
        to_py(py, &flags)
    }

    /// Lists recorded risk flags in a realm, optionally filtered by status.
    #[pyo3(signature = (realm_id, status=None, limit=100))]
    fn list_flags(
        &self,
        py: Python<'_>,
        realm_id: &str,
        status: Option<&str>,
        limit: i64,
    ) -> PyResult<Py<PyAny>> {
        let realm = parse_realm(realm_id)?;
        let st = status.map(parse_risk_status).transpose()?;
        let risk = self.inner.clone();
        let flags = run_async(py, &self.rt, move || async move {
            risk.list_flags(&realm, st, limit).await
        })?;
        to_py(py, &flags)
    }

    /// Resolves or triages a risk flag (`open`, `investigating`, `dismissed`, `confirmed`).
    #[allow(clippy::too_many_arguments)]
    fn resolve_flag(
        &self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        flag_id: &str,
        status: &str,
    ) -> PyResult<Py<PyAny>> {
        let ctx = parse_admin(operator_id, reason)?;
        let realm = parse_realm(realm_id)?;
        let fid = parse_flag(flag_id)?;
        let st = parse_risk_status(status)?;
        let risk = self.inner.clone();
        let resolved = run_async(py, &self.rt, move || async move {
            risk.resolve_flag(&ctx, &realm, fid, st).await
        })?;
        to_py(py, &resolved)
    }
}
