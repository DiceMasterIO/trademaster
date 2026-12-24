//! PostgreSQL-backed `PgEconomy` and async anti-RMT `RiskEngine` exposed to Python.
//!
//! All PostgreSQL network I/O executes on an embedded Tokio runtime inside `py.detach(...)`
//! so Python's thread state / GIL is always released while waiting on the database.

use crate::args::{arg, int, knob, sized};
use crate::context::Resolver;
use crate::convert::{
    days_arg, from_py, hours_arg, overlay, parse_account, parse_admin, parse_binding, parse_bucket,
    parse_char, parse_container, parse_currency, parse_datetime, parse_flag, parse_idem,
    parse_instance, parse_listing, parse_lock_kind, parse_lock_ref, parse_metadata_patch,
    parse_opt_char, parse_opt_datetime, parse_priority, parse_provider_tx, parse_realm,
    parse_risk_status, parse_rollback_mode, parse_template, parse_trade, parse_tx, py_to_json,
    search_filter, seconds_arg, to_py,
};
use crate::errors::{argument_error, guard, invalid, map_err};
use crate::runtime::ProcessRuntime;
use crate::views::view;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use trademaster_domain::{
    AuctionSearchFilter, CraftRequest, PostAuctionRequest, PreparedAuctionBuyoutToken,
    PreparedCraftToken, PreparedTradeCommitToken, PreparedTransferToken, TemplateId, TemplateRule,
};
use trademaster_pg::archival::PartitionArchiveOptions;
use trademaster_pg::{OutboxCursor, PgConfig, PgEconomy as RustPgEconomy, TemplateRulePatch};
use trademaster_risk::{RiskConfig, RiskEngine as RustRiskEngine};

fn positive_seconds(field: &str, secs: i64) -> PyResult<chrono::Duration> {
    if secs < 1 {
        return Err(invalid(field, "must be >= 1"));
    }
    seconds_arg(field, secs)
}

/// Production PostgreSQL-backed Trademaster economy engine.
#[pyclass(name = "PgEconomy", frozen)]
pub struct PyPgEconomy {
    pub(crate) rt: Arc<ProcessRuntime>,
    pub(crate) inner: RustPgEconomy,
}

#[pymethods]
impl PyPgEconomy {
    /// Connects to PostgreSQL. Options left as `None` keep the engine's defaults.
    #[staticmethod]
    #[pyo3(signature = (database_url, schema="ledger", max_connections=16, pgbouncer_transaction_pooling=true, *, lock_timeout_ms=None, statement_timeout_ms=None, max_transient_retries=None, retry_base_backoff_ms=None, max_open_trades_per_character=None, max_active_listings_per_account=None, idempotency_ttl_secs=None, prepared_token_ttl_secs=None, default_trade_receive_container=None, server_node_id=None, maintenance_statement_timeout_ms=None, max_trade_ttl_secs=None, max_auction_duration_secs=None, auction_payout_review_window_secs=None, payout_screening=None, rejected_attempt_retention_secs=None, outbox_retention_secs=None, closed_escrow_retention_secs=None, min_connections=None, acquire_timeout_ms=None, idle_connection_timeout_ms=None, max_connection_lifetime_ms=None, idle_in_transaction_timeout_ms=None, player_operation_timeout_ms=None))]
    #[allow(clippy::too_many_arguments)]
    fn connect(
        py: Python<'_>,
        database_url: &str,
        schema: &str,
        #[pyo3(from_py_with = arg::max_connections)] max_connections: i64,
        pgbouncer_transaction_pooling: bool,
        #[pyo3(from_py_with = arg::lock_timeout_ms)] lock_timeout_ms: Option<i64>,
        #[pyo3(from_py_with = arg::statement_timeout_ms)] statement_timeout_ms: Option<i64>,
        #[pyo3(from_py_with = arg::max_transient_retries)] max_transient_retries: Option<i64>,
        #[pyo3(from_py_with = arg::retry_base_backoff_ms)] retry_base_backoff_ms: Option<i64>,
        #[pyo3(from_py_with = arg::max_open_trades_per_character)]
        max_open_trades_per_character: Option<i64>,
        #[pyo3(from_py_with = arg::max_active_listings_cap)]
        max_active_listings_per_account: Option<i64>,
        #[pyo3(from_py_with = arg::idempotency_ttl_secs)] idempotency_ttl_secs: Option<i64>,
        #[pyo3(from_py_with = arg::prepared_token_ttl_override)] prepared_token_ttl_secs: Option<
            i64,
        >,
        default_trade_receive_container: Option<&str>,
        server_node_id: Option<&str>,
        #[pyo3(from_py_with = arg::maintenance_statement_timeout_ms)]
        maintenance_statement_timeout_ms: Option<i64>,
        #[pyo3(from_py_with = arg::max_trade_ttl_secs)] max_trade_ttl_secs: Option<i64>,
        #[pyo3(from_py_with = arg::max_auction_duration_secs)] max_auction_duration_secs: Option<
            i64,
        >,
        #[pyo3(from_py_with = arg::auction_payout_review_window_secs)]
        auction_payout_review_window_secs: Option<i64>,
        payout_screening: Option<&Bound<'_, PyAny>>,
        #[pyo3(from_py_with = arg::rejected_attempt_retention_secs)]
        rejected_attempt_retention_secs: Option<i64>,
        #[pyo3(from_py_with = arg::outbox_retention_secs)] outbox_retention_secs: Option<i64>,
        #[pyo3(from_py_with = arg::closed_escrow_retention_secs)]
        closed_escrow_retention_secs: Option<i64>,
        #[pyo3(from_py_with = arg::min_connections)] min_connections: Option<i64>,
        #[pyo3(from_py_with = arg::acquire_timeout_ms)] acquire_timeout_ms: Option<i64>,
        #[pyo3(from_py_with = arg::idle_connection_timeout_ms)] idle_connection_timeout_ms: Option<
            i64,
        >,
        #[pyo3(from_py_with = arg::max_connection_lifetime_ms)] max_connection_lifetime_ms: Option<
            i64,
        >,
        #[pyo3(from_py_with = arg::idle_in_transaction_timeout_ms)] idle_in_transaction_timeout_ms: Option<i64>,
        #[pyo3(from_py_with = arg::player_operation_timeout_ms)]
        player_operation_timeout_ms: Option<i64>,
    ) -> PyResult<Self> {
        guard(|| {
            const MAX_MS: i64 = i32::MAX as i64;
            let mut cfg = PgConfig::with_schema(schema);
            cfg.pgbouncer_transaction_pooling = pgbouncer_transaction_pooling;
            knob(
                &mut cfg.max_connections,
                "max_connections",
                Some(max_connections),
                1..=10_000,
            )?;
            knob(
                &mut cfg.lock_timeout_ms,
                "lock_timeout_ms",
                lock_timeout_ms,
                1..=MAX_MS,
            )?;
            knob(
                &mut cfg.statement_timeout_ms,
                "statement_timeout_ms",
                statement_timeout_ms,
                1..=MAX_MS,
            )?;
            knob(
                &mut cfg.max_transient_retries,
                "max_transient_retries",
                max_transient_retries,
                0..=100,
            )?;
            knob(
                &mut cfg.retry_base_backoff_ms,
                "retry_base_backoff_ms",
                retry_base_backoff_ms,
                0..=60_000,
            )?;
            knob(
                &mut cfg.max_open_trades_per_character,
                "max_open_trades_per_character",
                max_open_trades_per_character,
                1..=i64::MAX,
            )?;
            knob(
                &mut cfg.max_active_listings_per_account,
                "max_active_listings_per_account",
                max_active_listings_per_account,
                1..=i64::MAX,
            )?;
            if let Some(secs) = idempotency_ttl_secs {
                cfg.idempotency_ttl = positive_seconds("idempotency_ttl_secs", secs)?;
            }
            if let Some(secs) = prepared_token_ttl_secs {
                cfg.prepared_token_ttl = positive_seconds("prepared_token_ttl_secs", secs)?;
            }
            if let Some(container) = default_trade_receive_container {
                cfg.default_trade_receive_container = parse_container(container)?;
            }
            if let Some(node) = server_node_id {
                if node.is_empty() || node.contains('\0') {
                    return Err(invalid("server_node_id", "must be non-empty without NUL"));
                }
                cfg.server_node_id = Some(node.to_string());
            }
            knob(
                &mut cfg.maintenance_statement_timeout_ms,
                "maintenance_statement_timeout_ms",
                maintenance_statement_timeout_ms,
                1..=MAX_MS,
            )?;
            knob(
                &mut cfg.min_connections,
                "min_connections",
                min_connections,
                0..=10_000,
            )?;
            for (target, field, value) in [
                (
                    &mut cfg.acquire_timeout_ms,
                    "acquire_timeout_ms",
                    acquire_timeout_ms,
                ),
                (
                    &mut cfg.idle_connection_timeout_ms,
                    "idle_connection_timeout_ms",
                    idle_connection_timeout_ms,
                ),
                (
                    &mut cfg.max_connection_lifetime_ms,
                    "max_connection_lifetime_ms",
                    max_connection_lifetime_ms,
                ),
                (
                    &mut cfg.idle_in_transaction_timeout_ms,
                    "idle_in_transaction_timeout_ms",
                    idle_in_transaction_timeout_ms,
                ),
                (
                    &mut cfg.player_operation_timeout_ms,
                    "player_operation_timeout_ms",
                    player_operation_timeout_ms,
                ),
            ] {
                knob(target, field, value, 1..=MAX_MS)?;
            }
            // Signs and bounds are checked by `PgConfig::validate` on connect.
            for (target, field, value) in [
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
                (
                    &mut cfg.rejected_attempt_retention,
                    "rejected_attempt_retention_secs",
                    rejected_attempt_retention_secs,
                ),
                (
                    &mut cfg.outbox_retention,
                    "outbox_retention_secs",
                    outbox_retention_secs,
                ),
                (
                    &mut cfg.closed_escrow_retention,
                    "closed_escrow_retention_secs",
                    closed_escrow_retention_secs,
                ),
            ] {
                if let Some(secs) = value {
                    *target = seconds_arg(field, secs)?;
                }
            }
            if let Some(screening) = payout_screening {
                cfg.payout_screening =
                    overlay(screening, &cfg.payout_screening, "payout_screening")?;
            }
            let url = database_url.to_string();
            let (rt, inner) = ProcessRuntime::connect(py, move || async move {
                RustPgEconomy::connect(&url, cfg).await
            })?;
            Ok(Self { rt, inner })
        })
    }

    /// Player operations only.
    fn player(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        guard(|| view(slf.as_any(), "PlayerView"))
    }

    /// Audited admin and LiveOps operations only.
    fn admin(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        guard(|| view(slf.as_any(), "PgAdminView"))
    }

    /// Background sweeper operations only.
    fn sweeper(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        guard(|| view(slf.as_any(), "PgSweeperView"))
    }

    /// Forensic read operations only.
    fn debug(slf: &Bound<'_, Self>) -> PyResult<Py<PyAny>> {
        guard(|| view(slf.as_any(), "DebugView"))
    }

    /// Transactional outbox consumer operations.
    fn outbox(&self) -> PyResult<PyOutboxView> {
        guard(|| {
            Ok(PyOutboxView {
                rt: Arc::clone(&self.rt),
                inner: self.inner.clone(),
            })
        })
    }

    /// Returns the configured PostgreSQL schema namespace.
    fn schema(&self) -> PyResult<String> {
        guard(|| Ok({ self.inner.config().schema.clone() }))
    }

    /// Runs embedded idempotent schema migrations and pre-creates weekly partitions.
    fn migrate(&self, py: Python<'_>) -> PyResult<()> {
        guard(|| {
            let econ = self.inner.clone();
            self.rt.run(py, move || async move { econ.migrate().await })
        })
    }

    /// Runs global conservation-of-mass, lock bijection, and escrow verification under `REPEATABLE READ`.
    fn verify_invariants(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        guard(|| {
            let econ = self.inner.clone();
            let rep = self.rt.run(
                py,
                move || async move { econ.admin().verify_invariants().await },
            )?;
            to_py(py, &rep)
        })
    }

    /// Writes periodic `REPEATABLE READ` balance checkpoints per `(realm, currency)`.
    fn write_balance_checkpoints(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        guard(|| {
            let econ = self.inner.clone();
            let cps = self.rt.run(py, move || async move {
                econ.admin().write_balance_checkpoints().await
            })?;
            to_py(py, &cps)
        })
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
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let acc = parse_account(account_id)?;
            let ch = parse_opt_char(character_id)?;
            let cur = parse_currency(currency_id)?;
            let econ = self.inner.clone();
            self.rt.run(py, move || async move {
                econ.player()
                    .spendable_balance(&realm, &acc, ch.as_ref(), &cur)
                    .await
            })
        })
    }

    /// Reads an item instance by UUID, returning `None` if absent.
    fn get_item(&self, py: Python<'_>, realm_id: &str, instance_id: &str) -> PyResult<Py<PyAny>> {
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let iid = parse_instance(instance_id)?;
            let econ = self.inner.clone();
            let item = self.rt.run(py, move || async move {
                econ.player().get_item(&realm, iid).await
            })?;
            to_py(py, &item)
        })
    }

    /// Reads an auction listing by UUID, returning `None` if absent.
    fn get_auction(&self, py: Python<'_>, realm_id: &str, listing_id: &str) -> PyResult<Py<PyAny>> {
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let lid = parse_listing(listing_id)?;
            let econ = self.inner.clone();
            let listing = self.rt.run(py, move || async move {
                econ.player().get_auction(&realm, lid).await
            })?;
            to_py(py, &listing)
        })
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
        #[pyo3(from_py_with = arg::amount)] amount: i64,
        idempotency_key: &str,
        bucket: &str,
        character_id: Option<&str>,
        expires_at: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let acc = parse_account(account_id)?;
            let ch = parse_opt_char(character_id)?;
            let cur = parse_currency(currency_id)?;
            let b = parse_bucket(bucket)?;
            let exp = parse_opt_datetime(expires_at, "expires_at")?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let res = self.rt.run(py, move || async move {
                econ.admin()
                    .grant_currency(&ctx, &realm, &acc, ch.as_ref(), &cur, b, exp, amount, &idem)
                    .await
            })?;
            to_py(py, &res)
        })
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
        #[pyo3(from_py_with = arg::amount)] amount: i64,
        idempotency_key: &str,
        bucket: &str,
        character_id: Option<&str>,
        expires_at: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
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
            let res = self.rt.run(py, move || async move {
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
        })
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
        #[pyo3(from_py_with = arg::amount)] amount: i64,
        idempotency_key: &str,
        priority: &str,
        from_character: Option<&str>,
        to_character: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let from_acc = parse_account(from_account)?;
            let to_acc = parse_account(to_account)?;
            let from_ch = parse_opt_char(from_character)?;
            let to_ch = parse_opt_char(to_character)?;
            let cur = parse_currency(currency_id)?;
            let prio = parse_priority(priority)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let res = self.rt.run(py, move || async move {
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
        })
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
        #[pyo3(from_py_with = arg::quantity)] quantity: i64,
        idempotency_key: &str,
        binding_policy: &str,
        metadata: Option<&Bound<'_, PyAny>>,
        character_id: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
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
            let econ = self.inner.clone();
            let item = self.rt.run(py, move || async move {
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
        })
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
        #[pyo3(from_py_with = arg::quantity)] quantity: i64,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let iid = parse_instance(instance_id)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let rem = self.rt.run(py, move || async move {
                econ.admin()
                    .burn_item(&ctx, &realm, iid, quantity, &idem)
                    .await
            })?;
            to_py(py, &rem)
        })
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
        #[pyo3(from_py_with = arg::expected_version)] expected_version: Option<i64>,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let iid = parse_instance(instance_id)?;
            let to_acc = parse_account(to_account)?;
            let to_ch = parse_opt_char(to_character)?;
            let to_cont = parse_container(to_container)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let item = self.rt.run(py, move || async move {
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
        })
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
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let iid = parse_instance(instance_id)?;
            let to_acc = parse_account(to_account)?;
            let to_ch = parse_opt_char(to_character)?;
            let to_cont = parse_container(to_container)?;
            let econ = self.inner.clone();
            let tok = self.rt.run(py, move || async move {
                econ.player()
                    .prepare_transfer_item(&realm, &actor, iid, &to_acc, to_ch.as_ref(), &to_cont)
                    .await
            })?;
            to_py(py, &tok)
        })
    }

    /// Commits a prepared item transfer token after verifying optimistic version and TTL.
    fn commit_prepared_transfer(
        &self,
        py: Python<'_>,
        token: &Bound<'_, PyAny>,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let tok: PreparedTransferToken = from_py(token, "PreparedTransferToken")?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let item = self.rt.run(py, move || async move {
                econ.player().commit_prepared_transfer(&tok, &idem).await
            })?;
            to_py(py, &item)
        })
    }

    /// Splits `split_qty` units out of an existing stack into a new child instance.
    fn split_item(
        &self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        instance_id: &str,
        #[pyo3(from_py_with = arg::split_qty)] split_qty: i64,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let iid = parse_instance(instance_id)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let res = self.rt.run(py, move || async move {
                econ.player()
                    .split_item(&realm, &actor, iid, split_qty, &idem)
                    .await
            })?;
            to_py(py, &res)
        })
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
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let src = parse_instance(source_id)?;
            let dst = parse_instance(target_id)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let res = self.rt.run(py, move || async move {
                econ.player()
                    .merge_items(&realm, &actor, src, dst, &idem)
                    .await
            })?;
            to_py(py, &res)
        })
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
        #[pyo3(from_py_with = arg::required_version)] expected_version: i64,
        patch_value: &Bound<'_, PyAny>,
        idempotency_key: &str,
        mode: &str,
        #[pyo3(from_py_with = arg::affect_quantity)] affect_quantity: Option<i64>,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let iid = parse_instance(instance_id)?;
            let patch = parse_metadata_patch(mode, py_to_json(patch_value, "patch_value")?)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let item = self.rt.run(py, move || async move {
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
        })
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
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let iid = parse_instance(instance_id)?;
            let kind = parse_lock_kind(lock_kind)?;
            let lref = parse_lock_ref(lock_ref)?;
            let exp = parse_opt_datetime(expires_at, "expires_at")?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let item = self.rt.run(py, move || async move {
                econ.player()
                    .lock_item(&realm, &actor, iid, kind, &lref, exp, &idem)
                    .await
            })?;
            to_py(py, &item)
        })
    }

    /// Binds a bind-on-equip item to the character equipping it; call it on equip.
    fn bind_item(
        &self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        instance_id: &str,
        character_id: &str,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let iid = parse_instance(instance_id)?;
            let character = parse_char(character_id)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let item = self.rt.run(py, move || async move {
                econ.player()
                    .bind_item(&realm, &actor, iid, &character, &idem)
                    .await
            })?;
            to_py(py, &item)
        })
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
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let iid = parse_instance(instance_id)?;
            let lref = parse_lock_ref(lock_ref)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let item = self.rt.run(py, move || async move {
                econ.player()
                    .unlock_item(&realm, &actor, iid, &lref, &idem)
                    .await
            })?;
            to_py(py, &item)
        })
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
        guard(|| {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let iid = parse_instance(instance_id)?;
            let econ = self.inner.clone();
            let item = self.rt.run(py, move || async move {
                econ.admin().force_unlock_item(&ctx, &realm, iid).await
            })?;
            to_py(py, &item)
        })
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
        #[pyo3(from_py_with = arg::ttl_secs)] ttl_secs: i64,
        idempotency_key: &str,
        initiator_character: Option<&str>,
        counterparty_character: Option<&str>,
        initiator_receive_container: Option<&str>,
        counterparty_receive_container: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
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
            let ttl = seconds_arg("ttl_secs", ttl_secs)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let trade = self.rt.run(py, move || async move {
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
        })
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
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let tid = parse_trade(trade_id)?;
            let iid = parse_instance(instance_id)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let trade = self.rt.run(py, move || async move {
                econ.player()
                    .add_trade_item(&realm, &actor, tid, iid, &idem)
                    .await
            })?;
            to_py(py, &trade)
        })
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
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let tid = parse_trade(trade_id)?;
            let iid = parse_instance(instance_id)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let trade = self.rt.run(py, move || async move {
                econ.player()
                    .remove_trade_item(&realm, &actor, tid, iid, &idem)
                    .await
            })?;
            to_py(py, &trade)
        })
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
        #[pyo3(from_py_with = arg::amount)] amount: i64,
        idempotency_key: &str,
        priority: &str,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let tid = parse_trade(trade_id)?;
            let cur = parse_currency(currency_id)?;
            let prio = parse_priority(priority)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let trade = self.rt.run(py, move || async move {
                econ.player()
                    .set_trade_currency(&realm, &actor, tid, &cur, amount, prio, &idem)
                    .await
            })?;
            to_py(py, &trade)
        })
    }

    /// Confirms a trade at `expected_revision`.
    fn confirm_trade(
        &self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        trade_id: &str,
        #[pyo3(from_py_with = arg::expected_revision)] expected_revision: i64,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let tid = parse_trade(trade_id)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let trade = self.rt.run(py, move || async move {
                econ.player()
                    .confirm_trade(&realm, &actor, tid, expected_revision, &idem)
                    .await
            })?;
            to_py(py, &trade)
        })
    }

    /// Atomically commits a mutually confirmed P2P trade at `expected_revision`.
    fn commit_trade(
        &self,
        py: Python<'_>,
        realm_id: &str,
        actor_account: &str,
        trade_id: &str,
        #[pyo3(from_py_with = arg::expected_revision)] expected_revision: i64,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let tid = parse_trade(trade_id)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let trade = self.rt.run(py, move || async move {
                econ.player()
                    .commit_trade(&realm, &actor, tid, expected_revision, &idem)
                    .await
            })?;
            to_py(py, &trade)
        })
    }

    /// Lock-free Prepare step returning a TOCTOU-safe `PreparedTradeCommitToken`.
    fn prepare_trade_commit(
        &self,
        py: Python<'_>,
        realm_id: &str,
        trade_id: &str,
        #[pyo3(from_py_with = arg::expected_revision)] expected_revision: i64,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let tid = parse_trade(trade_id)?;
            let econ = self.inner.clone();
            let tok = self.rt.run(py, move || async move {
                econ.player()
                    .prepare_trade_commit(&realm, tid, expected_revision)
                    .await
            })?;
            to_py(py, &tok)
        })
    }

    /// Commits a previously prepared trade token after verifying revision, item versions, and TTL.
    fn commit_prepared_trade(
        &self,
        py: Python<'_>,
        actor_account: &str,
        token: &Bound<'_, PyAny>,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let actor = parse_account(actor_account)?;
            let tok: PreparedTradeCommitToken = from_py(token, "PreparedTradeCommitToken")?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let trade = self.rt.run(py, move || async move {
                econ.player()
                    .commit_prepared_trade(&actor, &tok, &idem)
                    .await
            })?;
            to_py(py, &trade)
        })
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
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let actor = parse_account(actor_account)?;
            let tid = parse_trade(trade_id)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let trade = self.rt.run(py, move || async move {
                econ.player().cancel_trade(&realm, &actor, tid, &idem).await
            })?;
            to_py(py, &trade)
        })
    }

    /// Atomically executes a multi-stack crafting recipe with catalysts and currency fees.
    fn craft(
        &self,
        py: Python<'_>,
        request: &Bound<'_, PyAny>,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let req: CraftRequest = from_py(request, "CraftRequest")?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let res = self.rt.run(
                py,
                move || async move { econ.player().craft(&req, &idem).await },
            )?;
            to_py(py, &res)
        })
    }

    /// Lock-free Prepare step returning a TOCTOU-safe `PreparedCraftToken`.
    fn prepare_craft(&self, py: Python<'_>, request: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        guard(|| {
            let req: CraftRequest = from_py(request, "CraftRequest")?;
            let econ = self.inner.clone();
            let tok = self.rt.run(
                py,
                move || async move { econ.player().prepare_craft(req).await },
            )?;
            to_py(py, &tok)
        })
    }

    /// Commits a previously prepared craft token after verifying item versions and TTL.
    fn commit_prepared_craft(
        &self,
        py: Python<'_>,
        token: &Bound<'_, PyAny>,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let tok: PreparedCraftToken = from_py(token, "PreparedCraftToken")?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let res = self.rt.run(py, move || async move {
                econ.player().commit_prepared_craft(&tok, &idem).await
            })?;
            to_py(py, &res)
        })
    }

    /// Posts an escrow-backed auction listing.
    fn create_auction(
        &self,
        py: Python<'_>,
        request: &Bound<'_, PyAny>,
        idempotency_key: &str,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let req: PostAuctionRequest = from_py(request, "PostAuctionRequest")?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let res = self.rt.run(py, move || async move {
                econ.player().create_auction(&req, &idem).await
            })?;
            to_py(py, &res)
        })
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
        #[pyo3(from_py_with = arg::bid_amount)] bid_amount: i64,
        idempotency_key: &str,
        priority: &str,
        bidder_character: Option<&str>,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let lid = parse_listing(listing_id)?;
            let bidder = parse_account(bidder_account)?;
            let ch = parse_opt_char(bidder_character)?;
            let cont = parse_container(receive_container)?;
            let prio = parse_priority(priority)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let res = self.rt.run(py, move || async move {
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
        })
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
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let lid = parse_listing(listing_id)?;
            let buyer = parse_account(buyer_account)?;
            let ch = parse_opt_char(buyer_character)?;
            let cont = parse_container(receive_container)?;
            let prio = parse_priority(priority)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let res = self.rt.run(py, move || async move {
                econ.player()
                    .buyout_auction(&realm, lid, &buyer, ch.as_ref(), &cont, prio, &idem)
                    .await
            })?;
            to_py(py, &res)
        })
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
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let lid = parse_listing(listing_id)?;
            let buyer = parse_account(buyer_account)?;
            let ch = parse_opt_char(buyer_character)?;
            let cont = parse_container(receive_container)?;
            let econ = self.inner.clone();
            let tok = self.rt.run(py, move || async move {
                econ.player()
                    .prepare_auction_buyout(&realm, lid, buyer, ch, cont)
                    .await
            })?;
            to_py(py, &tok)
        })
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
        guard(|| {
            let tok: PreparedAuctionBuyoutToken = from_py(token, "PreparedAuctionBuyoutToken")?;
            let prio = parse_priority(priority)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let res = self.rt.run(py, move || async move {
                econ.player()
                    .commit_prepared_auction_buyout(&tok, prio, &idem)
                    .await
            })?;
            to_py(py, &res)
        })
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
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let lid = parse_listing(listing_id)?;
            let seller = parse_account(seller_account)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let res = self.rt.run(py, move || async move {
                econ.player()
                    .cancel_auction(&realm, lid, &seller, &idem)
                    .await
            })?;
            to_py(py, &res)
        })
    }

    /// Queries the CQRS `auction_search_projection` without locking hot auction rows.
    fn search_auctions(&self, py: Python<'_>, filter: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        guard(|| {
            let f: AuctionSearchFilter = search_filter(filter)?;
            let econ = self.inner.clone();
            let rows = self.rt.run(py, move || async move {
                econ.player().search_auctions(&f).await
            })?;
            to_py(py, &rows)
        })
    }

    /// Replaces a template's live-patch rule. Every field is written; to change some and
    /// keep the rest use `patch_template_rule`.
    #[allow(clippy::too_many_arguments)]
    fn set_template_rule(
        &self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        template_id: &str,
        #[pyo3(from_py_with = arg::max_stack_size)] max_stack_size: i64,
        binding_policy: &str,
        retired: bool,
        frozen: bool,
    ) -> PyResult<()> {
        guard(|| {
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
            self.rt.run(py, move || async move {
                econ.admin().set_template_rule(&ctx, &rule).await
            })
        })
    }

    /// Changes only the given fields of a template's rule and returns the stored rule. A
    /// template without a rule needs all four.
    #[pyo3(signature = (operator_id, reason, realm_id, template_id, *, max_stack_size=None, binding_policy=None, retired=None, frozen=None))]
    #[allow(clippy::too_many_arguments)]
    fn patch_template_rule(
        &self,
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
        guard(|| {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let template = parse_template(template_id)?;
            let patch = TemplateRulePatch {
                max_stack_size,
                binding_policy: binding_policy.map(parse_binding).transpose()?,
                retired,
                frozen,
            };
            let econ = self.inner.clone();
            let rule = self.rt.run(py, move || async move {
                econ.admin()
                    .patch_template_rule(&ctx, &realm, &template, patch)
                    .await
            })?;
            to_py(py, &rule)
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
        guard(|| {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let econ = self.inner.clone();
            self.rt.run(py, move || async move {
                econ.admin().set_trading_paused(&ctx, &realm, paused).await
            })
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
        guard(|| {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let econ = self.inner.clone();
            self.rt.run(py, move || async move {
                econ.admin().set_auctions_paused(&ctx, &realm, paused).await
            })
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
        guard(|| {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let acc = parse_account(account_id)?;
            let econ = self.inner.clone();
            self.rt.run(py, move || async move {
                econ.admin()
                    .set_account_quarantine(&ctx, &realm, &acc, quarantined)
                    .await
            })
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
        guard(|| {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let lid = parse_listing(listing_id)?;
            let until = parse_datetime(hold_until, "hold_until")?;
            let econ = self.inner.clone();
            let res = self.rt.run(py, move || async move {
                econ.admin()
                    .set_auction_payout_hold(&ctx, &realm, lid, until)
                    .await
            })?;
            to_py(py, &res)
        })
    }

    /// Holds a listing's seller payout until at least `hold_until` (RFC3339); never shortens
    /// an existing hold.
    fn extend_auction_payout_hold(
        &self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        listing_id: &str,
        hold_until: &str,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let lid = parse_listing(listing_id)?;
            let until = parse_datetime(hold_until, "hold_until")?;
            let econ = self.inner.clone();
            let res = self.rt.run(py, move || async move {
                econ.admin()
                    .extend_auction_payout_hold(&ctx, &realm, lid, until)
                    .await
            })?;
            to_py(py, &res)
        })
    }

    /// Reconciles ledger totals after archived partitions were lost. A dry run unless
    /// `execute` is true.
    #[pyo3(signature = (operator_id, reason, realm_id, execute=false))]
    fn rebase_ledger_totals(
        &self,
        py: Python<'_>,
        operator_id: &str,
        reason: &str,
        realm_id: &str,
        execute: bool,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let econ = self.inner.clone();
            let report = self.rt.run(py, move || async move {
                econ.admin()
                    .rebase_ledger_totals(&ctx, &realm, execute)
                    .await
            })?;
            to_py(py, &report)
        })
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
        guard(|| {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let acc = parse_account(account_id)?;
            let econ = self.inner.clone();
            let id = self.rt.run(py, move || async move {
                econ.admin().anonymize_subject(&ctx, &realm, &acc).await
            })?;
            to_py(py, &id)
        })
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
        guard(|| {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let tid = parse_tx(target_tx_id)?;
            let m = parse_rollback_mode(mode)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let rep = self.rt.run(py, move || async move {
                econ.admin().rollback_tx(&ctx, &realm, tid, m, &idem).await
            })?;
            to_py(py, &rep)
        })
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
        guard(|| {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let ptx = parse_provider_tx(provider_tx_id)?;
            let idem = parse_idem(idempotency_key)?;
            let econ = self.inner.clone();
            let res = self.rt.run(py, move || async move {
                econ.admin()
                    .execute_chargeback_clawback(&ctx, &realm, &ptx, auto_quarantine, &idem)
                    .await
            })?;
            to_py(py, &res)
        })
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
        #[pyo3(from_py_with = arg::discovery_hours)] discovery_hours: i64,
    ) -> PyResult<u64> {
        guard(|| {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let tpls: Vec<TemplateId> = template_ids
                .iter()
                .map(|s| parse_template(s))
                .collect::<PyResult<_>>()?;
            let discovery = hours_arg("discovery_hours", discovery_hours)?;
            let econ = self.inner.clone();
            self.rt.run(py, move || async move {
                econ.admin()
                    .reset_market_baseline(&ctx, &realm, &tpls, discovery)
                    .await
            })
        })
    }

    /// Sweeps expired P2P trades (`FOR UPDATE SKIP LOCKED`).
    ///
    /// Returns only the number completed: rows that failed are left out. Use `sweep_all`
    /// to see them.
    #[pyo3(signature = (batch_size=100))]
    fn sweep_expired_trades(
        &self,
        py: Python<'_>,
        #[pyo3(from_py_with = int::batch_size)] batch_size: i64,
    ) -> PyResult<usize> {
        guard(|| {
            let econ = self.inner.clone();
            self.rt.run(py, move || async move {
                econ.sweeper().sweep_expired_trades(batch_size).await
            })
        })
    }

    /// Sweeps expired custom item locks.
    ///
    /// Returns only the number completed: rows that failed are left out. Use `sweep_all`
    /// to see them.
    #[pyo3(signature = (batch_size=100))]
    fn sweep_expired_locks(
        &self,
        py: Python<'_>,
        #[pyo3(from_py_with = int::batch_size)] batch_size: i64,
    ) -> PyResult<u64> {
        guard(|| {
            let econ = self.inner.clone();
            self.rt.run(py, move || async move {
                econ.sweeper().sweep_expired_locks(batch_size).await
            })
        })
    }

    /// Sweeps expired auctions, settling winning bids or returning unsold items.
    ///
    /// Returns only the number completed: rows that failed are left out. Use `sweep_all`
    /// to see them.
    #[pyo3(signature = (batch_size=100))]
    fn sweep_expired_auctions(
        &self,
        py: Python<'_>,
        #[pyo3(from_py_with = int::batch_size)] batch_size: i64,
    ) -> PyResult<usize> {
        guard(|| {
            let econ = self.inner.clone();
            self.rt.run(py, move || async move {
                econ.sweeper().sweep_expired_auctions(batch_size).await
            })
        })
    }

    /// Releases auction seller proceeds whose delayed payout holds have matured.
    ///
    /// Returns only the number completed: rows that failed are left out. Use `sweep_all`
    /// to see them.
    #[pyo3(signature = (batch_size=100))]
    fn sweep_due_auction_payouts(
        &self,
        py: Python<'_>,
        #[pyo3(from_py_with = int::batch_size)] batch_size: i64,
    ) -> PyResult<usize> {
        guard(|| {
            let econ = self.inner.clone();
            self.rt.run(py, move || async move {
                econ.sweeper().sweep_due_auction_payouts(batch_size).await
            })
        })
    }

    /// Runs advisory-locked singleton maintenance (weekly partition pre-creation & idempotency pruning).
    fn maintain_singleton(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        guard(|| {
            let econ = self.inner.clone();
            let rep = self.rt.run(py, move || async move {
                econ.sweeper().maintain_singleton().await
            })?;
            to_py(py, &rep)
        })
    }

    /// Detaches weekly partitions older than `retention_days` for zero-vacuum Parquet/S3 archival.
    #[pyo3(signature = (retention_days=90))]
    fn detach_expired_partitions(
        &self,
        py: Python<'_>,
        #[pyo3(from_py_with = arg::retention_days)] retention_days: i64,
    ) -> PyResult<Vec<String>> {
        guard(|| {
            days_arg("retention_days", retention_days)?;
            let econ = self.inner.clone();
            self.rt.run(py, move || async move {
                econ.sweeper()
                    .detach_expired_partitions(retention_days)
                    .await
            })
        })
    }

    /// Runs every sweep and then maintenance, whatever fails on the way. Failures are part
    /// of the summary, not an exception: check `summary["ok"]`.
    #[pyo3(signature = (batch_size=100))]
    fn sweep_all(
        &self,
        py: Python<'_>,
        #[pyo3(from_py_with = int::batch_size)] batch_size: i64,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let econ = self.inner.clone();
            let summary = self.rt.run(py, move || async move {
                Ok(econ.sweeper().sweep_all(batch_size).await)
            })?;
            let out = to_py(py, &summary)?;
            out.bind(py).set_item("ok", summary.is_ok())?;
            Ok(out)
        })
    }

    /// Detaches expired weekly partitions, reporting the ones that could not be detached.
    #[pyo3(signature = (retention_days=90))]
    fn detach_partitions(
        &self,
        py: Python<'_>,
        #[pyo3(from_py_with = arg::retention_days)] retention_days: i64,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            days_arg("retention_days", retention_days)?;
            let econ = self.inner.clone();
            let report = self.rt.run(py, move || async move {
                econ.sweeper().detach_partitions(retention_days).await
            })?;
            to_py(py, &report)
        })
    }

    /// Lists the detached weekly partition tables still in the schema.
    fn list_detached_partitions(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        guard(|| {
            let econ = self.inner.clone();
            self.rt.run(py, move || async move {
                econ.sweeper().list_detached_partitions().await
            })
        })
    }

    /// Writes a detached partition and its manifest under `output_dir`.
    #[pyo3(signature = (table_name, output_dir, compress_gzip=true))]
    fn export_detached_partition(
        &self,
        py: Python<'_>,
        table_name: &str,
        output_dir: PathBuf,
        compress_gzip: bool,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let table = table_name.to_string();
            let econ = self.inner.clone();
            let artifact = self.rt.run(py, move || async move {
                econ.sweeper()
                    .export_detached_partition(&table, &output_dir, compress_gzip)
                    .await
            })?;
            to_py(py, &artifact)
        })
    }

    /// Drops a detached partition table, exported or not.
    fn drop_detached_partition(&self, py: Python<'_>, table_name: &str) -> PyResult<bool> {
        guard(|| {
            let table = table_name.to_string();
            let econ = self.inner.clone();
            self.rt.run(py, move || async move {
                econ.sweeper().drop_detached_partition(&table).await
            })
        })
    }

    /// Detaches, exports and optionally drops expired partitions. Check `failures` in the
    /// report even when the call succeeds.
    #[pyo3(signature = (retention_days, output_dir, compress_gzip=true, drop_after_export=false, include_already_detached=true))]
    fn archive_expired_partitions(
        &self,
        py: Python<'_>,
        #[pyo3(from_py_with = arg::retention_days)] retention_days: i64,
        output_dir: PathBuf,
        compress_gzip: bool,
        drop_after_export: bool,
        include_already_detached: bool,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            days_arg("retention_days", retention_days)?;
            let mut options = PartitionArchiveOptions::new(retention_days, output_dir);
            options.compress_gzip = compress_gzip;
            options.drop_after_export = drop_after_export;
            options.include_already_detached = include_already_detached;
            let econ = self.inner.clone();
            let report = self.rt.run(py, move || async move {
                econ.sweeper().archive_expired_partitions(&options).await
            })?;
            to_py(py, &report)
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
        #[pyo3(from_py_with = sized::limit)] limit: usize,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let tid = parse_trade(trade_id)?;
            let cur_opt = cursor.map(ToOwned::to_owned);
            let econ = self.inner.clone();
            let page = self.rt.run(py, move || async move {
                econ.debug()
                    .debug_trade(&realm, tid, cur_opt.as_deref(), limit)
                    .await
            })?;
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
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let lid = parse_listing(listing_id)?;
            let cur_opt = cursor.map(ToOwned::to_owned);
            let econ = self.inner.clone();
            let page = self.rt.run(py, move || async move {
                econ.debug()
                    .debug_listing(&realm, lid, cur_opt.as_deref(), limit)
                    .await
            })?;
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
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let iid = parse_instance(instance_id)?;
            let cur_opt = cursor.map(ToOwned::to_owned);
            let econ = self.inner.clone();
            let page = self.rt.run(py, move || async move {
                econ.debug()
                    .trace_item(&realm, iid, cur_opt.as_deref(), limit)
                    .await
            })?;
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
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let acc = parse_account(account_id)?;
            let from_dt = parse_opt_datetime(from_ts, "from_ts")?;
            let to_dt = parse_opt_datetime(to_ts, "to_ts")?;
            let cur_opt = cursor.map(ToOwned::to_owned);
            let econ = self.inner.clone();
            let page = self.rt.run(py, move || async move {
                econ.debug()
                    .debug_player(&realm, &acc, from_dt, to_dt, cur_opt.as_deref(), limit)
                    .await
            })?;
            to_py(py, &page)
        })
    }
}

/// Commit-ordered, at-least-once consumption of the outbox (`PgEconomy.outbox()`).
///
/// An event can be delivered again, so consumers deduplicate on `outbox_id`.
#[pyclass(name = "OutboxView")]
pub struct PyOutboxView {
    rt: Arc<ProcessRuntime>,
    inner: RustPgEconomy,
}

#[pymethods]
impl PyOutboxView {
    /// Registers a consumer at the oldest retained event; a no-op if it exists.
    fn register(&self, py: Python<'_>, consumer_id: &str) -> PyResult<()> {
        guard(|| {
            let consumer = consumer_id.to_string();
            let econ = self.inner.clone();
            self.rt.run(py, move || async move {
                econ.outbox().register(&consumer).await
            })
        })
    }

    /// Forgets a consumer so it no longer holds back pruning; `False` if unknown.
    fn unregister(&self, py: Python<'_>, consumer_id: &str) -> PyResult<bool> {
        guard(|| {
            let consumer = consumer_id.to_string();
            let econ = self.inner.clone();
            self.rt.run(py, move || async move {
                econ.outbox().unregister(&consumer).await
            })
        })
    }

    /// Events after the last acknowledged one, without moving the cursor.
    #[pyo3(signature = (consumer_id, limit=100))]
    fn poll(
        &self,
        py: Python<'_>,
        consumer_id: &str,
        #[pyo3(from_py_with = int::limit)] limit: i64,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let consumer = consumer_id.to_string();
            let econ = self.inner.clone();
            let events = self.rt.run(py, move || async move {
                econ.outbox().poll(&consumer, limit).await
            })?;
            to_py(py, &events)
        })
    }

    /// Acknowledges everything up to the `cursor` of a delivery; `False` if already there.
    fn ack(&self, py: Python<'_>, consumer_id: &str, cursor: &Bound<'_, PyAny>) -> PyResult<bool> {
        guard(|| {
            let consumer = consumer_id.to_string();
            let cursor: OutboxCursor = from_py(cursor, "OutboxCursor")?;
            let econ = self.inner.clone();
            self.rt.run(py, move || async move {
                econ.outbox().ack(&consumer, &cursor).await
            })
        })
    }
}

/// Async anti-RMT & gold-laundering risk engine consuming `outbox_events` off the hot path.
#[pyclass(subclass, name = "RiskEngine")]
pub struct PyRiskEngine {
    rt: Arc<ProcessRuntime>,
    inner: RustRiskEngine,
}

#[pymethods]
impl PyRiskEngine {
    /// Creates a `RiskEngine` attached to an existing `PgEconomy` connection pool.
    #[new]
    #[pyo3(signature = (economy, config=None))]
    fn new(economy: &Bound<'_, PyAny>, config: Option<&Bound<'_, PyAny>>) -> PyResult<Self> {
        guard(|| {
            let economy = economy.cast::<PyPgEconomy>().map_err(|_| {
                argument_error(
                    economy.py(),
                    "ArgumentTypeError",
                    "economy",
                    "must be a PgEconomy",
                )
            })?;
            let economy = economy.get();
            economy.rt.check_process()?;
            let cfg = match config {
                Some(obj) => from_py::<RiskConfig>(obj, "RiskConfig")?,
                None => RiskConfig::default(),
            };
            cfg.validate().map_err(map_err)?;
            Ok(Self {
                rt: Arc::clone(&economy.rt),
                inner: RustRiskEngine::new(economy.inner.clone(), cfg),
            })
        })
    }

    /// Recomputes 10% trimmed-median rolling market baselines under an advisory lock.
    fn refresh_baselines(&self, py: Python<'_>) -> PyResult<usize> {
        guard(|| {
            let risk = self.inner.clone();
            self.rt
                .run(py, move || async move { risk.refresh_baselines().await })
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
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let tpl = parse_template(template_id)?;
            let cur = parse_currency(currency_id)?;
            let bucket = valuation_bucket.to_string();
            let risk = self.inner.clone();
            let base = self.rt.run(py, move || async move {
                risk.get_baseline(&realm, &tpl, &bucket, &cur).await
            })?;
            to_py(py, &base)
        })
    }

    /// Consumes new outbox events for `consumer_id`, evaluates all 7 RMT rules and emits
    /// risk flags.
    ///
    /// `context_tags` is resolved per pair: either a callable
    /// `(realm_id, subject_ids) -> dict | None`, or a mapping from
    /// `(subject_a, subject_b)` (either order) to a tags dict.
    ///
    /// When the callable raises, the poll ends before that event. The flags of the events
    /// already evaluated are returned and the next call raises; the exception is raised at
    /// once if there were none, or if it is not an `Exception` (such as `KeyboardInterrupt`).
    /// Flags not returned are in `list_flags`.
    #[pyo3(signature = (consumer_id="default", batch_size=200, context_tags=None))]
    fn poll_outbox(
        &self,
        py: Python<'_>,
        consumer_id: &str,
        #[pyo3(from_py_with = int::batch_size)] batch_size: i64,
        context_tags: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let cid = consumer_id.to_string();
            let resolver = Resolver::new(context_tags)?;
            let risk = self.inner.clone();
            let poll = self.rt.run(py, move || async move {
                risk.poll_outbox_fallible(&cid, batch_size, |realm, subjects| {
                    resolver.resolve(realm, subjects)
                })
                .await
            })?;
            match poll.stopped_by {
                Some(err) if poll.evaluated == 0 || !err.is_instance_of::<PyException>(py) => {
                    Err(err)
                }
                _ => to_py(py, &poll.flags),
            }
        })
    }

    /// Lists events that could not be evaluated, or not completely, newest first.
    #[pyo3(signature = (include_resolved=false, limit=100))]
    fn list_dead_letters(
        &self,
        py: Python<'_>,
        include_resolved: bool,
        #[pyo3(from_py_with = int::limit)] limit: i64,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let risk = self.inner.clone();
            let letters = self.rt.run(py, move || async move {
                risk.list_dead_letters(include_resolved, limit).await
            })?;
            to_py(py, &letters)
        })
    }

    /// Counts unresolved dead letters, of one consumer or of all.
    #[pyo3(signature = (consumer_id=None))]
    fn count_dead_letters(&self, py: Python<'_>, consumer_id: Option<&str>) -> PyResult<i64> {
        guard(|| {
            let risk = self.inner.clone();
            let consumer = consumer_id.map(str::to_string);
            self.rt.run(py, move || async move {
                risk.count_dead_letters(consumer.as_deref()).await
            })
        })
    }

    /// Evaluates the event of a dead letter again and returns the flags it raises. Raises, and
    /// keeps the dead letter, when it fails again. `context_tags` as for `poll_outbox`.
    #[pyo3(signature = (dead_letter_id, context_tags=None))]
    fn retry_dead_letter(
        &self,
        py: Python<'_>,
        dead_letter_id: &str,
        context_tags: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let id = uuid::Uuid::parse_str(dead_letter_id)
                .map_err(|e| invalid("dead_letter_id", e.to_string()))?;
            let resolver = Resolver::new(context_tags)?;
            let risk = self.inner.clone();
            let outcome = self.rt.run(py, move || async move {
                risk.retry_dead_letter_fallible(id, |realm, subjects| {
                    resolver.resolve(realm, subjects)
                })
                .await
            })?;
            to_py(py, &outcome?)
        })
    }

    /// Lists recorded risk flags in a realm, optionally filtered by status.
    #[pyo3(signature = (realm_id, status=None, limit=100))]
    fn list_flags(
        &self,
        py: Python<'_>,
        realm_id: &str,
        status: Option<&str>,
        #[pyo3(from_py_with = int::limit)] limit: i64,
    ) -> PyResult<Py<PyAny>> {
        guard(|| {
            let realm = parse_realm(realm_id)?;
            let st = status.map(parse_risk_status).transpose()?;
            let risk = self.inner.clone();
            let flags = self.rt.run(py, move || async move {
                risk.list_flags(&realm, st, limit).await
            })?;
            to_py(py, &flags)
        })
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
        guard(|| {
            let ctx = parse_admin(operator_id, reason)?;
            let realm = parse_realm(realm_id)?;
            let fid = parse_flag(flag_id)?;
            let st = parse_risk_status(status)?;
            let risk = self.inner.clone();
            let resolved = self.rt.run(py, move || async move {
                risk.resolve_flag(&ctx, &realm, fid, st).await
            })?;
            to_py(py, &resolved)
        })
    }
}
