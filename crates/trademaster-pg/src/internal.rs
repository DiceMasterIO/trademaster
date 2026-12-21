//! Shared PostgreSQL transaction helpers, transient retry loop, zero-race idempotency,
//! strict lock-ordered entity loaders, multi-currency double-entry postings, GDPR subject
//! pseudonymization, and realm-scoped forensic event writers.

use crate::PgEconomy;
use crate::config::ClockSource;
use crate::error::{is_transient_sqlx_error, map_sqlx_error};
use chrono::{DateTime, Utc};
use rand::Rng;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{Postgres, Row, Transaction};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::str::FromStr;
use std::time::{Duration as StdDuration, Instant};
use trademaster_domain::events::OUTBOX_SCHEMA_VERSION;
use trademaster_domain::trade::{EscrowCurrencyLeg, TradeMutation};
use trademaster_domain::{
    AccountId, BindingPolicy, CharacterId, ContainerId, CorrelationId, CurrencyAccount,
    CurrencyBucket, CurrencyId, CurrencyPosting, EconomyError, EntityRef, EntityType, EntryId,
    EventId, EventSource, EventType, IdempotencyKey, InstanceId, ItemInstance, ItemLock, LockKind,
    LockRef, RealmId, Result, SubjectId, TemplateId, TemplateRule, TradeId, TradeSession,
    TradeSide, TradeStatus, TxId, canonical_request_hash, checked_add_i64,
    escrow_trade_account_key, validate_balanced_postings,
};
use uuid::Uuid;

/// Internal error distinguishing retryable Postgres transient/concurrency states from domain errors.
pub(crate) enum TxFailure {
    Retryable(String),
    Domain(EconomyError),
}

impl From<EconomyError> for TxFailure {
    fn from(value: EconomyError) -> Self {
        Self::Domain(value)
    }
}

impl From<sqlx::Error> for TxFailure {
    fn from(err: sqlx::Error) -> Self {
        if is_transient_sqlx_error(&err) {
            Self::Retryable(err.to_string())
        } else {
            Self::Domain(map_sqlx_error(err))
        }
    }
}

pub(crate) type TxResult<T> = std::result::Result<T, TxFailure>;

/// Outcome of claiming an idempotency key inside an active transaction.
pub(crate) enum IdempotencyClaim<T> {
    /// This transaction owns the key and should execute the mutation.
    Owned,
    /// A prior transaction already committed; return the exact cached response.
    Replay(T),
}

impl PgEconomy {
    /// Opens a PostgreSQL transaction configured with safe `SET LOCAL` timeouts and resolves
    /// authoritative `now` in a single SQL round-trip.
    pub(crate) async fn begin_tx(&self) -> TxResult<(Transaction<'_, Postgres>, DateTime<Utc>)> {
        let mut tx = self.pool.begin().await?;
        let lock_arg = format!("{}ms", self.config.lock_timeout_ms);
        let stmt_arg = format!("{}ms", self.config.statement_timeout_ms);
        let row = sqlx::query(
            "SELECT set_config('lock_timeout', $1, true), \
                    set_config('statement_timeout', $2, true), \
                    NOW() AS ts",
        )
        .bind(lock_arg)
        .bind(stmt_arg)
        .fetch_one(&mut *tx)
        .await?;

        let now = match &self.config.clock {
            ClockSource::PostgresServerTime => row.try_get::<DateTime<Utc>, _>("ts")?,
            ClockSource::Injected(clock) => clock.now(),
        };
        Ok((tx, now))
    }

    /// Generates a request-level correlation ID without an extra database round-trip.
    pub(crate) fn new_correlation_id(&self) -> CorrelationId {
        match &self.config.clock {
            ClockSource::PostgresServerTime => CorrelationId::from_uuid(Uuid::now_v7()),
            ClockSource::Injected(clock) => CorrelationId::new_v7(clock.now()),
        }
    }

    /// Resolves authoritative `now` outside a transaction (for read queries and rejection logging).
    pub(crate) async fn current_now(&self) -> Result<DateTime<Utc>> {
        match &self.config.clock {
            ClockSource::PostgresServerTime => {
                let row = sqlx::query("SELECT NOW() AS ts")
                    .fetch_one(&self.pool)
                    .await
                    .map_err(map_sqlx_error)?;
                row.try_get::<DateTime<Utc>, _>("ts")
                    .map_err(map_sqlx_error)
            }
            ClockSource::Injected(clock) => Ok(clock.now()),
        }
    }

    /// Executes an async transactional closure with automatic jittered retry on `40001`/`40P01`
    /// and rolled-back in-flight idempotency races.
    pub(crate) async fn execute_with_retries<T, F, Fut>(&self, op: F) -> Result<T>
    where
        F: FnMut(u32) -> Fut,
        Fut: Future<Output = TxResult<T>>,
    {
        self.execute_with_retries_counted(op)
            .await
            .map(|(val, _)| val)
    }

    /// Like [`Self::execute_with_retries`], also returning the number of retries performed.
    pub(crate) async fn execute_with_retries_counted<T, F, Fut>(
        &self,
        mut op: F,
    ) -> Result<(T, u32)>
    where
        F: FnMut(u32) -> Fut,
        Fut: Future<Output = TxResult<T>>,
    {
        let mut attempt = 0u32;
        loop {
            match op(attempt).await {
                Ok(val) => return Ok((val, attempt)),
                Err(TxFailure::Domain(e)) => return Err(e),
                Err(TxFailure::Retryable(msg)) => {
                    if attempt >= self.config.max_transient_retries {
                        return Err(EconomyError::Internal {
                            message: format!(
                                "exhausted {} transient retries: {msg}",
                                self.config.max_transient_retries
                            ),
                        });
                    }
                    attempt += 1;
                    let exp = 1u64.checked_shl(attempt.min(6)).unwrap_or(64);
                    let cap = self.config.retry_base_backoff_ms.saturating_mul(exp);
                    let jitter: u64 = rand::rng().random_range(1..=cap.max(1));
                    tracing::debug!(
                        attempt,
                        backoff_ms = jitter,
                        error = %msg,
                        "retrying transient postgres failure"
                    );
                    tokio::time::sleep(StdDuration::from_millis(jitter)).await;
                }
            }
        }
    }

    /// Shared execution wrapper for idempotent `PlayerOps` mutations:
    /// computes `canonical_request_hash`, opens a single-RTT transaction, claims & replays
    /// idempotency keys, commits, emits structured tracing metrics, and logs rejections
    /// out-of-transaction using opaque GDPR subject IDs.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn run_idempotent_player_op<'a, T, F, Fut>(
        &'a self,
        op_name: &'static str,
        realm_id: &RealmId,
        idempotency_key: &IdempotencyKey,
        request_payload: &Value,
        actor_account: &AccountId,
        rej_entity_type: Option<EntityType>,
        rej_entity_id: Option<String>,
        body: F,
    ) -> Result<T>
    where
        T: Serialize + for<'de> Deserialize<'de>,
        F: Fn(Transaction<'a, Postgres>, DateTime<Utc>, TxId, CorrelationId) -> Fut,
        Fut: Future<Output = TxResult<(Transaction<'a, Postgres>, T)>>,
    {
        let req_hash = canonical_request_hash(op_name, request_payload)?;
        let corr = self.new_correlation_id();
        let started = Instant::now();
        let body_ref = &body;
        let span = tracing::info_span!(
            "trademaster.player_op",
            op = op_name,
            realm_id = %realm_id,
            correlation_id = %corr,
            idempotency_key = %idempotency_key,
            actor_account_id = %actor_account,
        );

        let res = tracing::Instrument::instrument(
            self.execute_with_retries_counted(|_| {
                let req_hash = req_hash.clone();
                async move {
                    let (mut tx, now) = self.begin_tx().await?;
                    if let IdempotencyClaim::Replay(cached) = self
                        .claim_idempotency::<T>(&mut tx, realm_id, idempotency_key, &req_hash, now)
                        .await?
                    {
                        tx.commit().await?;
                        return Ok((cached, None, true));
                    }

                    let tx_id = TxId::new_v7(now);
                    let (mut tx, output) = body_ref(tx, now, tx_id, corr).await?;
                    self.complete_idempotency(&mut tx, realm_id, idempotency_key, &output)
                        .await?;
                    tx.commit().await?;
                    Ok((output, Some(tx_id), false))
                }
            }),
            span,
        )
        .await;

        let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        match res {
            Ok(((val, tx_id, replayed), retries)) => {
                tracing::info!(
                    op = op_name,
                    realm_id = %realm_id,
                    correlation_id = %corr,
                    idempotency_key = %idempotency_key,
                    actor_account_id = %actor_account,
                    tx_id = ?tx_id,
                    replayed,
                    retries,
                    duration_ms,
                    "player economy operation committed"
                );
                Ok(val)
            }
            Err(err) => {
                tracing::warn!(
                    op = op_name,
                    realm_id = %realm_id,
                    correlation_id = %corr,
                    idempotency_key = %idempotency_key,
                    actor_account_id = %actor_account,
                    error_code = err.code(),
                    duration_ms,
                    "player economy operation rejected"
                );
                self.log_rejection(
                    realm_id,
                    corr,
                    Some(idempotency_key),
                    Some(actor_account),
                    rej_entity_type,
                    rej_entity_id.as_deref(),
                    op_name,
                    &err,
                )
                .await;
                Err(err)
            }
        }
    }

    /// Zero-race idempotency claim (`INSERT ... ON CONFLICT DO NOTHING` + `FOR SHARE` replay).
    pub(crate) async fn claim_idempotency<T: for<'de> Deserialize<'de>>(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        key: &IdempotencyKey,
        request_hash: &str,
        now: DateTime<Utc>,
    ) -> TxResult<IdempotencyClaim<T>> {
        let insert_sql = self.sql(
            "INSERT INTO {{S}}.idempotency_keys \
             (realm_id, idempotency_key, request_hash, status, response_json, created_at, expires_at) \
             VALUES ($1, $2, $3, 'in_progress', NULL, $4, $5) \
             ON CONFLICT (realm_id, idempotency_key) DO NOTHING",
        );
        let res = sqlx::query(&insert_sql)
            .bind(realm_id.as_str())
            .bind(key.as_str())
            .bind(request_hash)
            .bind(now)
            .bind(now + self.config.idempotency_ttl)
            .execute(&mut **tx)
            .await?;

        if res.rows_affected() == 1 {
            return Ok(IdempotencyClaim::Owned);
        }

        // Another transaction already holds or committed this key; block via FOR SHARE until it finishes.
        let select_sql = self.sql(
            "SELECT request_hash, status, response_json \
             FROM {{S}}.idempotency_keys \
             WHERE realm_id = $1 AND idempotency_key = $2 \
             FOR SHARE",
        );
        let row = sqlx::query(&select_sql)
            .bind(realm_id.as_str())
            .bind(key.as_str())
            .fetch_optional(&mut **tx)
            .await?;

        let Some(row) = row else {
            return Err(TxFailure::Retryable(
                "concurrent idempotency holder rolled back".to_string(),
            ));
        };

        let stored_hash: String = row.try_get("request_hash")?;
        if stored_hash != request_hash {
            return Err(TxFailure::Domain(EconomyError::IdempotencyConflict {
                key: key.to_string(),
            }));
        }

        let status: String = row.try_get("status")?;
        if status != "completed" {
            return Err(TxFailure::Retryable(
                "idempotency row still in_progress".to_string(),
            ));
        }

        let response_json: Value = row
            .try_get::<Option<Value>, _>("response_json")?
            .ok_or_else(|| EconomyError::Internal {
                message: "completed idempotency row missing response_json".to_string(),
            })?;

        let decoded: T =
            serde_json::from_value(response_json).map_err(|e| EconomyError::Internal {
                message: format!("failed to decode cached idempotency response: {e}"),
            })?;
        Ok(IdempotencyClaim::Replay(decoded))
    }

    /// Marks an owned idempotency key completed with its serialized response payload.
    pub(crate) async fn complete_idempotency<T: Serialize>(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        key: &IdempotencyKey,
        response: &T,
    ) -> TxResult<()> {
        let json_val = serde_json::to_value(response).map_err(|e| EconomyError::Internal {
            message: format!("failed to serialize idempotency response: {e}"),
        })?;
        let sql = self.sql(
            "UPDATE {{S}}.idempotency_keys \
             SET status = 'completed', response_json = $3 \
             WHERE realm_id = $1 AND idempotency_key = $2",
        );
        sqlx::query(&sql)
            .bind(realm_id.as_str())
            .bind(key.as_str())
            .bind(json_val)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    /// Ensures a GDPR pseudonymous `SubjectId` exists for `(realm_id, account_id)` inside `tx`
    /// and returns that opaque UUID.
    pub(crate) async fn ensure_subject_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        account_id: &AccountId,
        now: DateTime<Utc>,
    ) -> TxResult<SubjectId> {
        let candidate = SubjectId::new_v7(now);
        let ins_sql = self.sql(
            "INSERT INTO {{S}}.subject_identities \
             (subject_id, realm_id, external_account_id, anonymized_at, created_at) \
             VALUES ($1, $2, $3, NULL, $4) \
             ON CONFLICT (realm_id, external_account_id) DO NOTHING \
             RETURNING subject_id",
        );
        if let Some(row) = sqlx::query(&ins_sql)
            .bind(candidate.as_uuid())
            .bind(realm_id.as_str())
            .bind(account_id.as_str())
            .bind(now)
            .fetch_optional(&mut **tx)
            .await?
        {
            return Ok(SubjectId::from_uuid(row.try_get("subject_id")?));
        }

        let sel_sql = self.sql(
            "SELECT subject_id FROM {{S}}.subject_identities \
             WHERE realm_id = $1 AND external_account_id = $2",
        );
        if let Some(row) = sqlx::query(&sel_sql)
            .bind(realm_id.as_str())
            .bind(account_id.as_str())
            .fetch_optional(&mut **tx)
            .await?
        {
            return Ok(SubjectId::from_uuid(row.try_get("subject_id")?));
        }
        Err(TxFailure::Retryable(
            "concurrent subject_identities modification".to_string(),
        ))
    }

    /// Resolves `(realm_id, account_id)` to its opaque `SubjectId` without mutating state.
    pub(crate) async fn lookup_subject_id(
        &self,
        realm_id: &RealmId,
        account_id: &AccountId,
    ) -> Result<Option<SubjectId>> {
        let sql = self.sql(
            "SELECT subject_id FROM {{S}}.subject_identities \
             WHERE realm_id = $1 AND external_account_id = $2",
        );
        let row = sqlx::query(&sql)
            .bind(realm_id.as_str())
            .bind(account_id.as_str())
            .fetch_optional(&self.pool)
            .await
            .map_err(map_sqlx_error)?;
        Ok(match row {
            Some(r) => Some(SubjectId::from_uuid(
                r.try_get("subject_id").map_err(map_sqlx_error)?,
            )),
            None => None,
        })
    }

    /// Ensures a GDPR pseudonymous `SubjectId` outside an aborted transaction (for rejection logging).
    async fn ensure_subject_outside_tx(
        &self,
        realm_id: &RealmId,
        account_id: &AccountId,
        now: DateTime<Utc>,
    ) -> Option<SubjectId> {
        let candidate = SubjectId::new_v7(now);
        let ins_sql = self.sql(
            "INSERT INTO {{S}}.subject_identities \
             (subject_id, realm_id, external_account_id, anonymized_at, created_at) \
             VALUES ($1, $2, $3, NULL, $4) \
             ON CONFLICT (realm_id, external_account_id) DO NOTHING \
             RETURNING subject_id",
        );
        if let Ok(Some(row)) = sqlx::query(&ins_sql)
            .bind(candidate.as_uuid())
            .bind(realm_id.as_str())
            .bind(account_id.as_str())
            .bind(now)
            .fetch_optional(&self.pool)
            .await
        {
            return row.try_get("subject_id").ok().map(SubjectId::from_uuid);
        }
        self.lookup_subject_id(realm_id, account_id)
            .await
            .ok()
            .flatten()
    }

    /// Logs a rejected attempt OUTSIDE any rolled-back transaction (best-effort, never masks error),
    /// pseudonymizing the actor account to its opaque `SubjectId`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn log_rejection(
        &self,
        realm_id: &RealmId,
        correlation_id: CorrelationId,
        idempotency_key: Option<&IdempotencyKey>,
        actor_account_id: Option<&AccountId>,
        entity_type: Option<EntityType>,
        entity_id: Option<&str>,
        action: &str,
        err: &EconomyError,
    ) {
        let now = match self.current_now().await {
            Ok(ts) => ts,
            Err(_) => return,
        };
        let actor_subj = match actor_account_id {
            Some(acc) => self
                .ensure_subject_outside_tx(realm_id, acc, now)
                .await
                .map(|s| s.to_string()),
            None => None,
        };
        let resolved_entity_id: Option<String> = if entity_type == Some(EntityType::Account) {
            actor_subj
                .clone()
                .or_else(|| entity_id.map(ToString::to_string))
        } else {
            entity_id.map(ToString::to_string)
        };

        let attempt_id = EventId::new_v7(now);
        let details =
            serde_json::to_value(err).unwrap_or_else(|_| json!({ "error": err.to_string() }));
        let sql = self.sql(
            "INSERT INTO {{S}}.rejected_attempts \
             (attempt_id, occurred_at, realm_id, correlation_id, idempotency_key, actor_account_id, \
              entity_type, entity_id, action, error_code, details) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
        );
        let _ = sqlx::query(&sql)
            .bind(attempt_id.as_uuid())
            .bind(now)
            .bind(realm_id.as_str())
            .bind(correlation_id.as_uuid())
            .bind(idempotency_key.map(IdempotencyKey::as_str))
            .bind(actor_subj.as_deref())
            .bind(entity_type.map(EntityType::as_str))
            .bind(resolved_entity_id.as_deref())
            .bind(action)
            .bind(err.code())
            .bind(details)
            .execute(&self.pool)
            .await;
    }

    /// Point-lookup circuit breaker, account quarantine, and frozen template checks.
    /// Uses PK / index lookups (`ANY($2)`) and never scans whole realm tables.
    pub(crate) async fn check_breakers_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        check_trading: bool,
        accounts: &[&AccountId],
        templates: &[&TemplateId],
    ) -> TxResult<()> {
        if check_trading {
            let cb_sql = self.sql(
                "SELECT trading_paused_reason FROM {{S}}.circuit_breakers WHERE realm_id = $1",
            );
            if let Some(row) = sqlx::query(&cb_sql)
                .bind(realm_id.as_str())
                .fetch_optional(&mut **tx)
                .await?
                && let Some(reason) = row.try_get::<Option<String>, _>("trading_paused_reason")?
            {
                return Err(TxFailure::Domain(EconomyError::CircuitBreakerActive {
                    scope: "trading".to_string(),
                    reason,
                }));
            }
        }

        if !accounts.is_empty() {
            let unique_accts: Vec<&str> = accounts
                .iter()
                .map(|a| a.as_str())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            let q_sql = self.sql(
                "SELECT account_id, reason FROM {{S}}.quarantined_accounts \
                 WHERE realm_id = $1 AND account_id = ANY($2) \
                 ORDER BY account_id ASC LIMIT 1",
            );
            if let Some(row) = sqlx::query(&q_sql)
                .bind(realm_id.as_str())
                .bind(&unique_accts)
                .fetch_optional(&mut **tx)
                .await?
            {
                return Err(TxFailure::Domain(EconomyError::AccountFrozen {
                    account_id: row.try_get("account_id")?,
                    reason: row.try_get("reason")?,
                }));
            }
        }

        if !templates.is_empty() {
            let unique_tmpls: Vec<&str> = templates
                .iter()
                .map(|t| t.as_str())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            let t_sql = self.sql(
                "SELECT template_id FROM {{S}}.template_rules \
                 WHERE realm_id = $1 AND template_id = ANY($2) AND frozen = TRUE \
                 ORDER BY template_id ASC LIMIT 1",
            );
            if let Some(row) = sqlx::query(&t_sql)
                .bind(realm_id.as_str())
                .bind(&unique_tmpls)
                .fetch_optional(&mut **tx)
                .await?
            {
                let tmpl: String = row.try_get("template_id")?;
                return Err(TxFailure::Domain(EconomyError::CircuitBreakerActive {
                    scope: format!("template:{tmpl}"),
                    reason: "template is frozen".to_string(),
                }));
            }
        }

        Ok(())
    }

    /// Checks whether auctions are paused via the realm circuit breaker.
    pub(crate) async fn check_auctions_open_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
    ) -> TxResult<()> {
        let cb_sql = self
            .sql("SELECT auctions_paused_reason FROM {{S}}.circuit_breakers WHERE realm_id = $1");
        if let Some(row) = sqlx::query(&cb_sql)
            .bind(realm_id.as_str())
            .fetch_optional(&mut **tx)
            .await?
            && let Some(reason) = row.try_get::<Option<String>, _>("auctions_paused_reason")?
        {
            return Err(TxFailure::Domain(EconomyError::CircuitBreakerActive {
                scope: "auctions".to_string(),
                reason,
            }));
        }
        Ok(())
    }

    /// Loads an optional live-patch template rule.
    pub(crate) async fn load_template_rule_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        template_id: &TemplateId,
    ) -> TxResult<Option<TemplateRule>> {
        let sql = self.sql(
            "SELECT max_stack_size, binding_policy, retired, frozen \
             FROM {{S}}.template_rules WHERE realm_id = $1 AND template_id = $2",
        );
        let Some(row) = sqlx::query(&sql)
            .bind(realm_id.as_str())
            .bind(template_id.as_str())
            .fetch_optional(&mut **tx)
            .await?
        else {
            return Ok(None);
        };
        let bp_str: String = row.try_get("binding_policy")?;
        Ok(Some(TemplateRule {
            realm_id: realm_id.clone(),
            template_id: template_id.clone(),
            max_stack_size: row.try_get("max_stack_size")?,
            binding_policy: BindingPolicy::from_str(&bp_str)?,
            retired: row.try_get("retired")?,
            frozen: row.try_get("frozen")?,
        }))
    }

    /// Locks one or more item instances in strict canonical `ORDER BY instance_id ASC FOR UPDATE` order.
    pub(crate) async fn lock_items_ordered_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        ids: &[InstanceId],
    ) -> TxResult<BTreeMap<InstanceId, ItemInstance>> {
        if ids.is_empty() {
            return Ok(BTreeMap::new());
        }
        let unique_sorted: Vec<Uuid> = ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(InstanceId::as_uuid)
            .collect();
        let sql = self.sql(
            "SELECT instance_id, realm_id, template_id, account_id, character_id, container_id, \
                    quantity, binding_policy, lock_kind, lock_ref, lock_expires_at, version, metadata \
             FROM {{S}}.item_instances \
             WHERE realm_id = $1 AND instance_id = ANY($2) \
             ORDER BY instance_id ASC \
             FOR UPDATE",
        );
        let rows = sqlx::query(&sql)
            .bind(realm_id.as_str())
            .bind(&unique_sorted)
            .fetch_all(&mut **tx)
            .await?;

        let mut map = BTreeMap::new();
        for row in rows {
            let item = decode_item_row(&row)?;
            map.insert(item.instance_id, item);
        }
        Ok(map)
    }

    /// Locks a single trade session (`FOR UPDATE`) and loads its offers and escrow legs.
    pub(crate) async fn lock_trade_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        trade_id: TradeId,
    ) -> TxResult<TradeSession> {
        let sql = self.sql(
            "SELECT trade_id, realm_id, revision, status, expires_at, created_at, \
                    initiator_account_id, initiator_character_id, initiator_receive_container, initiator_confirmed, \
                    counterparty_account_id, counterparty_character_id, counterparty_receive_container, counterparty_confirmed \
             FROM {{S}}.trade_sessions \
             WHERE realm_id = $1 AND trade_id = $2 \
             FOR UPDATE",
        );
        let row = sqlx::query(&sql)
            .bind(realm_id.as_str())
            .bind(trade_id.as_uuid())
            .fetch_optional(&mut **tx)
            .await?
            .ok_or_else(|| EconomyError::NotFound {
                entity_type: "trade".to_string(),
                entity_id: trade_id.to_string(),
            })?;

        self.hydrate_trade_offers_in_tx(tx, &row).await
    }

    pub(crate) async fn hydrate_trade_offers_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        row: &sqlx::postgres::PgRow,
    ) -> TxResult<TradeSession> {
        let trade_id = TradeId::from_uuid(row.try_get("trade_id")?);
        let realm_id = RealmId::new(row.try_get::<String, _>("realm_id")?)?;
        let status = TradeStatus::from_str(&row.try_get::<String, _>("status")?)?;
        let init_char: Option<String> = row.try_get("initiator_character_id")?;
        let other_char: Option<String> = row.try_get("counterparty_character_id")?;
        let init_recv = ContainerId::new(row.try_get::<String, _>("initiator_receive_container")?)?;
        let other_recv =
            ContainerId::new(row.try_get::<String, _>("counterparty_receive_container")?)?;

        let mut initiator = TradeSide::new(
            AccountId::new(row.try_get::<String, _>("initiator_account_id")?)?,
            init_char.map(CharacterId::new).transpose()?,
            init_recv,
        );
        initiator.confirmed = row.try_get("initiator_confirmed")?;

        let mut counterparty = TradeSide::new(
            AccountId::new(row.try_get::<String, _>("counterparty_account_id")?)?,
            other_char.map(CharacterId::new).transpose()?,
            other_recv,
        );
        counterparty.confirmed = row.try_get("counterparty_confirmed")?;

        let item_sql = self.sql(
            "SELECT side, instance_id FROM {{S}}.trade_item_offers WHERE trade_id = $1 ORDER BY instance_id ASC",
        );
        for r in sqlx::query(&item_sql)
            .bind(trade_id.as_uuid())
            .fetch_all(&mut **tx)
            .await?
        {
            let side: String = r.try_get("side")?;
            let iid = InstanceId::from_uuid(r.try_get("instance_id")?);
            if side == "initiator" {
                initiator.item_offers.insert(iid);
            } else {
                counterparty.item_offers.insert(iid);
            }
        }

        let cur_sql = self.sql(
            "SELECT side, currency_id, amount FROM {{S}}.trade_currency_offers WHERE trade_id = $1 ORDER BY currency_id ASC",
        );
        for r in sqlx::query(&cur_sql)
            .bind(trade_id.as_uuid())
            .fetch_all(&mut **tx)
            .await?
        {
            let side: String = r.try_get("side")?;
            let cur = CurrencyId::new(r.try_get::<String, _>("currency_id")?)?;
            let amt: i64 = r.try_get("amount")?;
            if side == "initiator" {
                initiator.currency_offers.insert(cur, amt);
            } else {
                counterparty.currency_offers.insert(cur, amt);
            }
        }

        let leg_sql = self.sql(
            "SELECT side, currency_id, source_account_key, bucket, expires_at, amount \
             FROM {{S}}.trade_currency_escrow_legs \
             WHERE trade_id = $1 \
             ORDER BY currency_id ASC, source_account_key ASC",
        );
        for r in sqlx::query(&leg_sql)
            .bind(trade_id.as_uuid())
            .fetch_all(&mut **tx)
            .await?
        {
            let side: String = r.try_get("side")?;
            let cur = CurrencyId::new(r.try_get::<String, _>("currency_id")?)?;
            let leg = EscrowCurrencyLeg {
                source_account_key: r.try_get("source_account_key")?,
                bucket: CurrencyBucket::from_str(&r.try_get::<String, _>("bucket")?)?,
                expires_at: r.try_get("expires_at")?,
                amount: r.try_get("amount")?,
            };
            if side == "initiator" {
                initiator.escrow_legs.entry(cur).or_default().push(leg);
            } else {
                counterparty.escrow_legs.entry(cur).or_default().push(leg);
            }
        }

        Ok(TradeSession {
            trade_id,
            realm_id,
            revision: row.try_get("revision")?,
            status,
            expires_at: row.try_get("expires_at")?,
            created_at: row.try_get("created_at")?,
            initiator,
            counterparty,
        })
    }

    /// Replaces the persisted escrow legs for `(trade_id, side, currency_id)`.
    pub(crate) async fn replace_escrow_legs_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        trade_id: TradeId,
        side_str: &str,
        currency_id: &CurrencyId,
        legs: &[EscrowCurrencyLeg],
    ) -> TxResult<()> {
        let del_sql = self.sql(
            "DELETE FROM {{S}}.trade_currency_escrow_legs \
             WHERE trade_id = $1 AND side = $2 AND currency_id = $3",
        );
        sqlx::query(&del_sql)
            .bind(trade_id.as_uuid())
            .bind(side_str)
            .bind(currency_id.as_str())
            .execute(&mut **tx)
            .await?;

        let ins_sql = self.sql(
            "INSERT INTO {{S}}.trade_currency_escrow_legs \
             (trade_id, side, currency_id, source_account_key, bucket, expires_at, amount) \
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        );
        for leg in legs {
            if leg.amount <= 0 {
                continue;
            }
            sqlx::query(&ins_sql)
                .bind(trade_id.as_uuid())
                .bind(side_str)
                .bind(currency_id.as_str())
                .bind(&leg.source_account_key)
                .bind(leg.bucket.as_str())
                .bind(leg.expires_at)
                .bind(leg.amount)
                .execute(&mut **tx)
                .await?;
        }
        Ok(())
    }

    /// Ensures a currency account row exists (`ON CONFLICT DO NOTHING`) without locking existing rows.
    /// `owner_key` must be an opaque `SubjectId` UUID string for players, or `"system"` / `"escrow"`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn ensure_currency_account_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        account_key: &str,
        realm_id: &RealmId,
        owner_key: &str,
        character_id: Option<&CharacterId>,
        currency_id: &CurrencyId,
        bucket: CurrencyBucket,
        expires_at: Option<DateTime<Utc>>,
        allow_negative: bool,
    ) -> TxResult<()> {
        let sql = self.sql(
            "INSERT INTO {{S}}.currency_accounts \
             (account_key, realm_id, account_id, character_id, currency_id, bucket, expires_at, balance, allow_negative, version) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, 0, $8, 1) \
             ON CONFLICT (account_key) DO NOTHING",
        );
        sqlx::query(&sql)
            .bind(account_key)
            .bind(realm_id.as_str())
            .bind(owner_key)
            .bind(character_id.map(CharacterId::as_str))
            .bind(currency_id.as_str())
            .bind(bucket.as_str())
            .bind(expires_at)
            .bind(allow_negative)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    /// Applies one or more balanced currency posting batches onto ALREADY-LOCKED currency accounts
    /// without issuing any secondary `FOR UPDATE` locks (guarantees zero AB-BA lock inversions).
    pub(crate) async fn apply_postings_on_locked_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        tx_id: TxId,
        batches: &[(CurrencyId, Vec<CurrencyPosting>)],
        locked: &BTreeMap<String, CurrencyAccount>,
        now: DateTime<Utc>,
    ) -> TxResult<()> {
        if batches.is_empty() {
            return Ok(());
        }

        let mut net: BTreeMap<String, i64> = BTreeMap::new();
        for (_, postings) in batches {
            validate_balanced_postings(postings)?;
            for leg in postings {
                let entry = net.entry(leg.account_key.clone()).or_insert(0);
                *entry = checked_add_i64(*entry, leg.delta, "aggregate_pg_posting")?;
            }
        }

        let mut updates: Vec<(String, i64)> = Vec::with_capacity(net.len());
        for (key, delta) in &net {
            let acc = locked.get(key).ok_or_else(|| EconomyError::NotFound {
                entity_type: "currency_account".to_string(),
                entity_id: key.clone(),
            })?;
            let next_bal = checked_add_i64(acc.balance, *delta, "apply_pg_posting")?;
            if !acc.allow_negative && next_bal < 0 {
                return Err(TxFailure::Domain(EconomyError::InsufficientFunds {
                    account_id: acc.account_id.to_string(),
                    currency_id: acc.currency_id.to_string(),
                    required: delta.saturating_neg(),
                    available: acc.balance,
                }));
            }
            updates.push((key.clone(), next_bal));
        }

        let upd_sql = self.sql(
            "UPDATE {{S}}.currency_accounts SET balance = $2, version = version + 1 WHERE account_key = $1",
        );
        for (key, next_bal) in updates {
            sqlx::query(&upd_sql)
                .bind(key)
                .bind(next_bal)
                .execute(&mut **tx)
                .await?;
        }

        let entry_sql = self.sql(
            "INSERT INTO {{S}}.ledger_entries \
             (entry_id, occurred_at, tx_id, realm_id, currency_id, account_key, delta) \
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        );
        for (currency_id, postings) in batches {
            for leg in postings {
                let entry_id = EntryId::new_v7(now);
                sqlx::query(&entry_sql)
                    .bind(entry_id.as_uuid())
                    .bind(now)
                    .bind(tx_id.as_uuid())
                    .bind(realm_id.as_str())
                    .bind(currency_id.as_str())
                    .bind(&leg.account_key)
                    .bind(leg.delta)
                    .execute(&mut **tx)
                    .await?;
            }
        }
        Ok(())
    }

    /// Atomically locks EVERY touched currency account across ALL currencies in ONE single
    /// `ORDER BY account_key ASC FOR UPDATE` pass, validates every posting batch, updates balances,
    /// and appends immutable double-entry rows to `ledger_entries`.
    pub(crate) async fn apply_multi_currency_postings_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        tx_id: TxId,
        batches: &[(CurrencyId, Vec<CurrencyPosting>)],
        now: DateTime<Utc>,
    ) -> TxResult<()> {
        if batches.is_empty() {
            return Ok(());
        }

        let mut all_keys: BTreeSet<String> = BTreeSet::new();
        for (_, postings) in batches {
            validate_balanced_postings(postings)?;
            for leg in postings {
                all_keys.insert(leg.account_key.clone());
            }
        }
        let sorted_keys: Vec<String> = all_keys.into_iter().collect();

        let lock_sql = self.sql(
            "SELECT account_key, realm_id, account_id, character_id, currency_id, bucket, \
                    expires_at, balance, allow_negative, version \
             FROM {{S}}.currency_accounts \
             WHERE account_key = ANY($1) \
             ORDER BY account_key ASC \
             FOR UPDATE",
        );
        let rows = sqlx::query(&lock_sql)
            .bind(&sorted_keys)
            .fetch_all(&mut **tx)
            .await?;

        let mut locked = BTreeMap::new();
        for row in rows {
            let acc = decode_currency_row(&row)?;
            locked.insert(acc.account_key.clone(), acc);
        }

        self.apply_postings_on_locked_in_tx(tx, realm_id, tx_id, batches, &locked, now)
            .await
    }

    /// Single-currency convenience wrapper around [`Self::apply_multi_currency_postings_in_tx`].
    pub(crate) async fn apply_postings_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        currency_id: &CurrencyId,
        tx_id: TxId,
        postings: &[CurrencyPosting],
        now: DateTime<Utc>,
    ) -> TxResult<()> {
        let batches = vec![(currency_id.clone(), postings.to_vec())];
        self.apply_multi_currency_postings_in_tx(tx, realm_id, tx_id, &batches, now)
            .await
    }

    /// Writes a committed event to `economy_event_log`, realm-scoped `event_entity_refs`,
    /// realm-scoped `entity_activity_bounds`, and `outbox_events` inside the exact same transaction.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn append_event_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        tx_id: TxId,
        correlation_id: CorrelationId,
        causation_id: Option<EventId>,
        idempotency_key: Option<&IdempotencyKey>,
        actor_ref: Option<&str>,
        actor_character_id: Option<&CharacterId>,
        source: EventSource,
        event_type: EventType,
        reason_code: Option<&str>,
        state_before: Option<Value>,
        state_after: Option<Value>,
        entity_refs: &[EntityRef],
        now: DateTime<Utc>,
    ) -> TxResult<EventId> {
        let event_id = EventId::new_v7(now);
        let ev_sql = self.sql(
            "INSERT INTO {{S}}.economy_event_log \
             (event_id, occurred_at, realm_id, tx_id, correlation_id, causation_id, idempotency_key, \
              actor_account_id, actor_character_id, source, server_node_id, event_type, reason_code, \
              state_before, state_after) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)",
        );
        sqlx::query(&ev_sql)
            .bind(event_id.as_uuid())
            .bind(now)
            .bind(realm_id.as_str())
            .bind(tx_id.as_uuid())
            .bind(correlation_id.as_uuid())
            .bind(causation_id.map(EventId::as_uuid))
            .bind(idempotency_key.map(IdempotencyKey::as_str))
            .bind(actor_ref)
            .bind(actor_character_id.map(CharacterId::as_str))
            .bind(source.as_str())
            .bind(self.config.server_node_id.as_deref())
            .bind(event_type.as_str())
            .bind(reason_code)
            .bind(&state_before)
            .bind(&state_after)
            .execute(&mut **tx)
            .await?;

        // Deduplicate & sort entity refs before upserting realm-scoped entity_activity_bounds.
        let sorted_refs: BTreeSet<&EntityRef> = entity_refs.iter().collect();
        let ref_sql = self.sql(
            "INSERT INTO {{S}}.event_entity_refs (realm_id, entity_type, entity_id, occurred_at, event_id) \
             VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
        );
        let bounds_sql = self.sql(
            "INSERT INTO {{S}}.entity_activity_bounds (realm_id, entity_type, entity_id, first_seen_at, last_seen_at) \
             VALUES ($1, $2, $3, $4, $4) \
             ON CONFLICT (realm_id, entity_type, entity_id) DO UPDATE \
             SET first_seen_at = LEAST({{S}}.entity_activity_bounds.first_seen_at, EXCLUDED.first_seen_at), \
                 last_seen_at  = GREATEST({{S}}.entity_activity_bounds.last_seen_at, EXCLUDED.last_seen_at)",
        );
        for er in &sorted_refs {
            sqlx::query(&ref_sql)
                .bind(realm_id.as_str())
                .bind(er.entity_type.as_str())
                .bind(&er.entity_id)
                .bind(now)
                .bind(event_id.as_uuid())
                .execute(&mut **tx)
                .await?;
            sqlx::query(&bounds_sql)
                .bind(realm_id.as_str())
                .bind(er.entity_type.as_str())
                .bind(&er.entity_id)
                .bind(now)
                .execute(&mut **tx)
                .await?;
        }

        let primary = entity_refs.first();
        let agg_type = primary.map_or(EntityType::Account, |r| r.entity_type);
        let agg_id = primary.map_or_else(
            || actor_ref.unwrap_or("system").to_string(),
            |r| r.entity_id.clone(),
        );
        let outbox_id = EventId::new_v7(now);
        let payload = json!({
            "event_id": event_id,
            "tx_id": tx_id,
            "causation_id": causation_id,
            "event_type": event_type.as_str(),
            "state_before": state_before,
            "state_after": state_after,
            "reason_code": reason_code,
        });
        let outbox_sql = self.sql(
            "INSERT INTO {{S}}.outbox_events \
             (outbox_id, schema_version, occurred_at, realm_id, event_type, aggregate_type, aggregate_id, payload) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        );
        sqlx::query(&outbox_sql)
            .bind(outbox_id.as_uuid())
            .bind(OUTBOX_SCHEMA_VERSION)
            .bind(now)
            .bind(realm_id.as_str())
            .bind(event_type.as_str())
            .bind(agg_type.as_str())
            .bind(agg_id)
            .bind(payload)
            .execute(&mut **tx)
            .await?;

        Ok(event_id)
    }

    /// Emits `TradeRevisionBumped` and (when confirmations were reset) `TradeUnconfirmed`
    /// linked to `parent_event_id` via `causation_id`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn append_trade_revision_events_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        trade_id: TradeId,
        actor_subj: SubjectId,
        tx_id: TxId,
        corr: CorrelationId,
        parent_event_id: EventId,
        idem: Option<&IdempotencyKey>,
        mutation: TradeMutation,
        now: DateTime<Utc>,
    ) -> TxResult<()> {
        let actor_str = actor_subj.to_string();
        let refs = [
            EntityRef::new(EntityType::Trade, trade_id.to_string()),
            EntityRef::new(EntityType::Account, actor_str.clone()),
        ];
        self.append_event_in_tx(
            tx,
            realm_id,
            tx_id,
            corr,
            Some(parent_event_id),
            idem,
            Some(&actor_str),
            None,
            EventSource::PlayerRpc,
            EventType::TradeRevisionBumped,
            None,
            Some(json!({ "revision": mutation.old_revision })),
            Some(json!({ "revision": mutation.new_revision })),
            &refs,
            now,
        )
        .await?;

        if mutation.confirmations_reset {
            self.append_event_in_tx(
                tx,
                realm_id,
                tx_id,
                corr,
                Some(parent_event_id),
                idem,
                Some(&actor_str),
                None,
                EventSource::PlayerRpc,
                EventType::TradeUnconfirmed,
                Some("revision_bumped"),
                Some(json!({ "confirmed": true })),
                Some(json!({ "confirmed": false, "revision": mutation.new_revision })),
                &refs,
                now,
            )
            .await?;
        }
        Ok(())
    }

    /// If `item` carried a lazily-expired lock being cleared by a mutation, emit an explicit
    /// `ItemUnlocked` forensic event (`reason_code = "lock_expired"`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn emit_lazy_unlock_if_expired_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        item: &ItemInstance,
        owner_subj: SubjectId,
        tx_id: TxId,
        corr: CorrelationId,
        now: DateTime<Utc>,
    ) -> TxResult<()> {
        if let Some(lock) = &item.lock
            && !lock.is_active_at(now)
        {
            let owner_str = owner_subj.to_string();
            self.append_event_in_tx(
                tx,
                &item.realm_id,
                tx_id,
                corr,
                None,
                None,
                Some(&owner_str),
                None,
                EventSource::ExpirySweeper,
                EventType::ItemUnlocked,
                Some("lock_expired"),
                Some(json!({ "lock": lock })),
                Some(json!({ "lock": null })),
                &[
                    EntityRef::new(EntityType::Item, item.instance_id.to_string()),
                    EntityRef::new(EntityType::Account, owner_str.clone()),
                ],
                now,
            )
            .await?;
        }
        Ok(())
    }

    /// Releases all item locks and refunds every escrowed currency leg back to its EXACT
    /// originating bucket for an already-locked `Open` trade.
    /// Strict lock order: `trade_sessions` (already locked) -> `item_instances ASC` ->
    /// `currency_accounts ASC` (ONE single multi-currency lock pass).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn release_trade_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        trade: &TradeSession,
        target_status: TradeStatus,
        event_type: EventType,
        source: EventSource,
        actor_ref: Option<&str>,
        tx_id: TxId,
        correlation_id: CorrelationId,
        idem: Option<&IdempotencyKey>,
        now: DateTime<Utc>,
    ) -> TxResult<TradeSession> {
        let item_ids: Vec<InstanceId> = trade
            .initiator
            .item_offers
            .iter()
            .chain(trade.counterparty.item_offers.iter())
            .copied()
            .collect();
        let locked_items = self
            .lock_items_ordered_in_tx(tx, &trade.realm_id, &item_ids)
            .await?;

        let unlock_sql = self.sql(
            "UPDATE {{S}}.item_instances \
             SET lock_kind = NULL, lock_ref = NULL, lock_expires_at = NULL, version = version + 1 \
             WHERE instance_id = $1",
        );
        for iid in locked_items.keys() {
            sqlx::query(&unlock_sql)
                .bind(iid.as_uuid())
                .execute(&mut **tx)
                .await?;
        }

        // Build exact-bucket refund batches across ALL currencies and apply in ONE lock pass.
        let mut by_currency: BTreeMap<CurrencyId, Vec<CurrencyPosting>> = BTreeMap::new();
        for side in [&trade.initiator, &trade.counterparty] {
            for (cur, legs) in &side.escrow_legs {
                let total: i64 = legs.iter().map(|l| l.amount).sum();
                if total <= 0 {
                    continue;
                }
                let escrow_key = escrow_trade_account_key(&trade.realm_id, trade.trade_id, cur);
                let list = by_currency.entry(cur.clone()).or_default();
                list.push(CurrencyPosting {
                    account_key: escrow_key,
                    delta: -total,
                });
                for leg in legs {
                    list.push(CurrencyPosting {
                        account_key: leg.source_account_key.clone(),
                        delta: leg.amount,
                    });
                }
            }
        }
        let batches: Vec<(CurrencyId, Vec<CurrencyPosting>)> = by_currency.into_iter().collect();
        self.apply_multi_currency_postings_in_tx(tx, &trade.realm_id, tx_id, &batches, now)
            .await?;

        let del_legs = self.sql("DELETE FROM {{S}}.trade_currency_escrow_legs WHERE trade_id = $1");
        sqlx::query(&del_legs)
            .bind(trade.trade_id.as_uuid())
            .execute(&mut **tx)
            .await?;

        let upd_trade = self.sql("UPDATE {{S}}.trade_sessions SET status = $2 WHERE trade_id = $1");
        sqlx::query(&upd_trade)
            .bind(trade.trade_id.as_uuid())
            .bind(target_status.as_str())
            .execute(&mut **tx)
            .await?;

        let init_subj = self
            .ensure_subject_in_tx(tx, &trade.realm_id, &trade.initiator.account_id, now)
            .await?;
        let other_subj = self
            .ensure_subject_in_tx(tx, &trade.realm_id, &trade.counterparty.account_id, now)
            .await?;

        let mut updated = trade.clone();
        updated.status = target_status;
        updated.initiator.escrow_legs.clear();
        updated.counterparty.escrow_legs.clear();

        let mut refs = vec![
            EntityRef::new(EntityType::Trade, trade.trade_id.to_string()),
            EntityRef::new(EntityType::Account, init_subj.to_string()),
            EntityRef::new(EntityType::Account, other_subj.to_string()),
        ];
        for iid in item_ids {
            refs.push(EntityRef::new(EntityType::Item, iid.to_string()));
        }

        self.append_event_in_tx(
            tx,
            &trade.realm_id,
            tx_id,
            correlation_id,
            None,
            idem,
            actor_ref,
            None,
            source,
            event_type,
            None,
            Some(json!({ "status": "open", "revision": trade.revision })),
            Some(json!({ "status": target_status.as_str(), "revision": trade.revision })),
            &refs,
            now,
        )
        .await?;

        Ok(updated)
    }
}

pub(crate) fn decode_item_row(row: &sqlx::postgres::PgRow) -> TxResult<ItemInstance> {
    let lock_kind_opt: Option<String> = row.try_get("lock_kind")?;
    let lock_ref_opt: Option<String> = row.try_get("lock_ref")?;
    let lock_exp_opt: Option<DateTime<Utc>> = row.try_get("lock_expires_at")?;
    let lock = match (lock_kind_opt, lock_ref_opt) {
        (Some(k), Some(r)) => Some(ItemLock {
            kind: LockKind::parse_db_str(&k)?,
            lock_ref: LockRef::new(r)?,
            expires_at: lock_exp_opt,
        }),
        _ => None,
    };
    let char_opt: Option<String> = row.try_get("character_id")?;
    Ok(ItemInstance {
        instance_id: InstanceId::from_uuid(row.try_get("instance_id")?),
        realm_id: RealmId::new(row.try_get::<String, _>("realm_id")?)?,
        template_id: TemplateId::new(row.try_get::<String, _>("template_id")?)?,
        account_id: AccountId::new(row.try_get::<String, _>("account_id")?)?,
        character_id: char_opt.map(CharacterId::new).transpose()?,
        container_id: ContainerId::new(row.try_get::<String, _>("container_id")?)?,
        quantity: row.try_get("quantity")?,
        binding_policy: BindingPolicy::from_str(&row.try_get::<String, _>("binding_policy")?)?,
        lock,
        version: row.try_get("version")?,
        metadata: row.try_get("metadata")?,
    })
}

pub(crate) fn decode_currency_row(row: &sqlx::postgres::PgRow) -> TxResult<CurrencyAccount> {
    let char_opt: Option<String> = row.try_get("character_id")?;
    Ok(CurrencyAccount {
        account_key: row.try_get("account_key")?,
        realm_id: RealmId::new(row.try_get::<String, _>("realm_id")?)?,
        account_id: AccountId::new(row.try_get::<String, _>("account_id")?)?,
        character_id: char_opt.map(CharacterId::new).transpose()?,
        currency_id: CurrencyId::new(row.try_get::<String, _>("currency_id")?)?,
        bucket: CurrencyBucket::from_str(&row.try_get::<String, _>("bucket")?)?,
        expires_at: row.try_get("expires_at")?,
        balance: row.try_get("balance")?,
        allow_negative: row.try_get("allow_negative")?,
        version: row.try_get("version")?,
    })
}
