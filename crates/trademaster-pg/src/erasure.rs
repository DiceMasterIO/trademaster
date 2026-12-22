//! GDPR erasure of external account ids.
//!
//! Immutable tables only ever hold the opaque subject id. Erasure replaces the external id with
//! the alias `erased:<subject id>` in every live table, so assets keep an owner and sweeps,
//! settlements, and refunds keep working, while nothing leads back to the player.
//!
//! It happens in two parts. One short transaction renames the live rows and the identity
//! together. Cached responses and rejected attempts, which nothing depends on, follow in small
//! transactions of their own; `pending_erasures` remembers them until they are done.

use crate::PgEconomy;
use crate::admin::AdminOps;
use crate::internal::{TxFailure, TxResult};
use crate::stmt;
use chrono::{DateTime, Utc};
use rand::Rng;
use serde_json::{Value, json};
use sqlx::{Postgres, Row, Transaction};
use trademaster_domain::{
    AccountId, AdminContext, CorrelationId, EconomyError, EntityRef, EntityType, EventSource,
    EventType, RealmId, Result, SubjectId, SubjectIdentity, TxId,
};
use uuid::Uuid;

/// Prefix of the account id that stands in for an erased player. Reserved: player operations
/// refuse such ids, and no account can be registered under one.
pub const ERASED_ACCOUNT_PREFIX: &str = "erased:";

/// Written in place of an account id that no longer belongs to anybody.
const ERASED_PLACEHOLDER: &str = "erased";

/// How long an erasure waits for any one lock. Everybody who needs the player's rows waits as
/// long for the erasure, so it rather starts over than hold on to them. Far below PostgreSQL's
/// default `deadlock_timeout` of a second, which keeps it out of other transactions' way when
/// one of them locks in another order, as rollbacks do with identities.
const LOCK_WAIT_MS: u64 = 100;
/// How long an erasure keeps starting over before it reports `Busy`.
const PATIENCE: std::time::Duration = std::time::Duration::from_secs(20);
/// Cached responses or rejections rewritten per transaction.
const REWRITE_BATCH: i64 = 500;
/// Rows from before schema version 6 examined at a time. They are read without locks.
const SCAN_BATCH: i64 = 5_000;

/// Fields of a player request that name an account other than the caller's.
const RECIPIENT_FIELDS: [&str; 3] = ["to_account", "to", "other"];

pub(crate) fn is_erased_alias(account_id: &str) -> bool {
    account_id.starts_with(ERASED_ACCOUNT_PREFIX)
}

pub(crate) fn erased_alias_error(field: &str) -> EconomyError {
    EconomyError::InvalidInput {
        field: field.to_string(),
        reason: format!("account ids starting with `{ERASED_ACCOUNT_PREFIX}` are reserved"),
    }
}

/// Refuses a player operation by, or in favour of, an erased player.
///
/// Applies to what the caller supplied only. Aliases the engine finds in stored trades,
/// listings, and items are legitimate.
pub(crate) fn reject_erased_accounts(actor: &AccountId, request: &Value) -> Result<()> {
    if is_erased_alias(actor.as_str()) {
        return Err(erased_alias_error("account_id"));
    }
    for field in RECIPIENT_FIELDS {
        if request
            .get(field)
            .and_then(Value::as_str)
            .is_some_and(is_erased_alias)
        {
            return Err(erased_alias_error(field));
        }
    }
    Ok(())
}

impl PgEconomy {
    /// Prepares the details of a rejection for storage. The operation that failed released its
    /// locks, so an account it names may have been erased since.
    pub(crate) async fn redact_erased_accounts_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        actor: Option<&AccountId>,
        details: &mut Value,
    ) -> TxResult<()> {
        // For somebody who is not part of a trade, the error names both participants in one
        // string. Take them from the trade again, locked so that an erasure either has already
        // replaced them or will find this row.
        let trade_id = details
            .get("entity_id")
            .and_then(Value::as_str)
            .and_then(|id| Uuid::parse_str(id).ok())
            .filter(|_| details.get("expected_account").is_some());
        let mut participants: Option<String> = None;
        if let Some(trade_id) = trade_id {
            participants = stmt::query_scalar(&self.sql(
                "SELECT initiator_account_id || ' or ' || counterparty_account_id \
                 FROM {{S}}.trade_sessions WHERE realm_id = $1 AND trade_id = $2 FOR SHARE",
            ))
            .bind(realm_id.as_str())
            .bind(trade_id)
            .fetch_optional(&mut **tx)
            .await?;
        }

        for field in ["account_id", "expected_account", "actual_account"] {
            let Some(named) = details.get(field).and_then(Value::as_str) else {
                continue;
            };
            let replacement = if field == "expected_account" && participants.is_some() {
                participants.take().unwrap_or_default()
            } else if actor.is_some_and(|a| a.as_str() == named)
                || named == "unknown"
                || self.identifies_subject_in_tx(tx, realm_id, named).await?
            {
                continue;
            } else {
                ERASED_PLACEHOLDER.to_string()
            };
            details[field] = Value::String(replacement);
        }
        Ok(())
    }

    /// Whether `named` is a current external id, locked against erasure, or a subject id.
    async fn identifies_subject_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        named: &str,
    ) -> TxResult<bool> {
        let external: Option<Uuid> = stmt::query_scalar(&self.sql(
            "SELECT subject_id FROM {{S}}.subject_identities \
             WHERE realm_id = $1 AND external_account_id = $2 FOR KEY SHARE",
        ))
        .bind(realm_id.as_str())
        .bind(named)
        .fetch_optional(&mut **tx)
        .await?;
        if external.is_some() {
            return Ok(true);
        }
        let Ok(subject) = Uuid::parse_str(named) else {
            return Ok(false);
        };
        Ok(stmt::query_scalar(&self.sql(
            "SELECT EXISTS (SELECT 1 FROM {{S}}.subject_identities \
                            WHERE realm_id = $1 AND subject_id = $2)",
        ))
        .bind(realm_id.as_str())
        .bind(subject)
        .fetch_one(&mut **tx)
        .await?)
    }

    /// Whether a live table names an account that has no identity, as erasures by releases
    /// before schema version 6 left behind.
    async fn has_unlinked_rows_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        realm_id: &RealmId,
        account_id: &AccountId,
    ) -> TxResult<bool> {
        Ok(stmt::query_scalar(&self.sql(
            "SELECT EXISTS (SELECT 1 FROM {{S}}.item_instances \
                            WHERE realm_id = $1 AND account_id = $2) \
                 OR EXISTS (SELECT 1 FROM {{S}}.quarantined_accounts \
                            WHERE realm_id = $1 AND account_id = $2) \
                 OR EXISTS (SELECT 1 FROM {{S}}.trade_sessions \
                            WHERE realm_id = $1 AND (initiator_account_id = $2 OR counterparty_account_id = $2)) \
                 OR EXISTS (SELECT 1 FROM {{S}}.auction_listings \
                            WHERE realm_id = $1 AND (seller_account_id = $2 OR highest_bidder_account_id = $2))",
        ))
        .bind(realm_id.as_str())
        .bind(account_id.as_str())
        .fetch_one(&mut **tx)
        .await?)
    }

    /// Replaces the player's id in every row the engine acts on, taking locks in the global
    /// order: trades, listings, items, each ascending. Returns `false` when nothing was left.
    async fn rename_live_rows_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        erasure: &Erasure,
    ) -> TxResult<bool> {
        let mut found = false;
        for (lock, update) in [
            (
                "SELECT trade_id FROM {{S}}.trade_sessions \
                 WHERE realm_id = $1 AND (initiator_account_id = $2 OR counterparty_account_id = $2) \
                 ORDER BY trade_id FOR UPDATE",
                "UPDATE {{S}}.trade_sessions \
                 SET initiator_account_id = CASE WHEN initiator_account_id = $2 THEN $3 ELSE initiator_account_id END, \
                     counterparty_account_id = CASE WHEN counterparty_account_id = $2 THEN $3 ELSE counterparty_account_id END \
                 WHERE realm_id = $1 AND trade_id = ANY($4)",
            ),
            (
                "SELECT listing_id FROM {{S}}.auction_listings \
                 WHERE realm_id = $1 AND (seller_account_id = $2 OR highest_bidder_account_id = $2) \
                 ORDER BY listing_id FOR UPDATE",
                "UPDATE {{S}}.auction_listings \
                 SET seller_account_id = CASE WHEN seller_account_id = $2 THEN $3 ELSE seller_account_id END, \
                     highest_bidder_account_id = CASE WHEN highest_bidder_account_id = $2 THEN $3 ELSE highest_bidder_account_id END \
                 WHERE realm_id = $1 AND listing_id = ANY($4)",
            ),
            (
                "SELECT instance_id FROM {{S}}.item_instances \
                 WHERE realm_id = $1 AND account_id = $2 ORDER BY instance_id FOR UPDATE",
                "UPDATE {{S}}.item_instances SET account_id = $3 \
                 WHERE realm_id = $1 AND instance_id = ANY($4) AND account_id = $2",
            ),
        ] {
            let ids: Vec<Uuid> = stmt::query_scalar(&self.sql(lock))
                .bind(&erasure.realm_id)
                .bind(&erasure.account_id)
                .fetch_all(&mut **tx)
                .await?;
            if ids.is_empty() {
                continue;
            }
            found = true;
            stmt::query(&self.sql(update))
                .bind(&erasure.realm_id)
                .bind(&erasure.account_id)
                .bind(erasure.alias())
                .bind(ids)
                .execute(&mut **tx)
                .await?;
        }
        let purchases = stmt::query(&self.sql(
            "UPDATE {{S}}.iap_currency_grants SET account_id = $3 \
             WHERE realm_id = $1 AND subject_id = $4 AND account_id = $2",
        ))
        .bind(&erasure.realm_id)
        .bind(&erasure.account_id)
        .bind(erasure.alias())
        .bind(erasure.subject_id.as_uuid())
        .execute(&mut **tx)
        .await?;
        let quarantine = stmt::query(&self.sql(
            "UPDATE {{S}}.quarantined_accounts SET account_id = $3 \
             WHERE realm_id = $1 AND account_id = $2",
        ))
        .bind(&erasure.realm_id)
        .bind(&erasure.account_id)
        .bind(erasure.alias())
        .execute(&mut **tx)
        .await?;
        Ok(found || purchases.rows_affected() + quarantine.rows_affected() > 0)
    }

    /// Rewrites everything that only quotes the id, then forgets the erasure. May be interrupted
    /// anywhere and repeated, also by several nodes at once.
    async fn finish_erasure(&self, erasure: &Erasure) -> Result<()> {
        for table in [QuotingTable::Responses, QuotingTable::Rejections] {
            while self
                .execute_with_retries(|_| async move {
                    let (mut tx, _) = self.begin_tx().await?;
                    let done = self.rewrite_mentions_in_tx(&mut tx, table, erasure).await?;
                    tx.commit().await?;
                    Ok(done)
                })
                .await?
                > 0
            {}
            self.rewrite_unindexed(table, erasure).await?;
        }
        self.execute_with_retries(|_| async move {
            let (mut tx, _) = self.begin_tx().await?;
            stmt::query(&self.sql("DELETE FROM {{S}}.pending_erasures WHERE subject_id = $1"))
                .bind(erasure.subject_id.as_uuid())
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            Ok(())
        })
        .await
    }

    /// Rewrites one batch of the rows indexed under the subject and takes them out of the index.
    ///
    /// The index is by subject, so rows of somebody who registered the same id again since are
    /// not touched. All rows of the erased player are there: whoever wrote one held a lock the
    /// erasure had to wait for.
    async fn rewrite_mentions_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table: QuotingTable,
        erasure: &Erasure,
    ) -> TxResult<usize> {
        let (name, id) = table.name_and_id();
        let ids: Vec<String> = stmt::query_scalar(&self.sql(&format!(
            "SELECT {id}::TEXT FROM {{{{S}}}}.{name} \
             WHERE mentioned_subjects @> ARRAY[$2] AND realm_id = $1 \
             ORDER BY {id} LIMIT $3 FOR UPDATE",
        )))
        .bind(&erasure.realm_id)
        .bind(erasure.subject_id.as_uuid())
        .bind(REWRITE_BATCH)
        .fetch_all(&mut **tx)
        .await?;
        if !ids.is_empty() {
            self.rewrite_rows_in_tx(tx, table, erasure, &ids).await?;
            stmt::query(&self.sql(&format!(
                "UPDATE {{{{S}}}}.{name} SET mentioned_subjects = array_remove(mentioned_subjects, $3) \
                 WHERE realm_id = $1 AND {id} = ANY($2::{})",
                table.id_array()
            )))
            .bind(&erasure.realm_id)
            .bind(&ids)
            .bind(erasure.subject_id.as_uuid())
            .execute(&mut **tx)
            .await?;
        }
        Ok(ids.len())
    }

    /// Reads the rows written before mentions were indexed. They are gone once the retention
    /// period has passed since the upgrade; until then this takes time but blocks nobody.
    async fn rewrite_unindexed(&self, table: QuotingTable, erasure: &Erasure) -> Result<()> {
        let (name, id) = table.name_and_id();
        let raw_ids = match table {
            QuotingTable::Responses => "",
            QuotingTable::Rejections => {
                "OR actor_account_id = $2 OR (entity_type = 'account' AND entity_id = $2) \
                 OR (error_code = 'UnauthorizedOwner' \
                     AND strpos(doc ->> 'expected_account', $2) > 0)"
            }
        };
        let extra = match table {
            QuotingTable::Responses => "response_json AS doc",
            QuotingTable::Rejections => {
                "details AS doc, actor_account_id, entity_type, entity_id, error_code"
            }
        };
        let scan = self.sql(&format!(
            "SELECT MAX({id}::TEXT), COUNT(*), \
                    COALESCE(array_agg({id}::TEXT) FILTER (WHERE \
                        strpos(doc::TEXT, to_json($2::TEXT)::TEXT) > 0 {raw_ids}), '{{}}') \
             FROM (SELECT {id}, {extra} FROM {{{{S}}}}.{name} \
                   WHERE mentioned_subjects IS NULL AND realm_id = $1 \
                     AND ($3::TEXT IS NULL OR {id} > $3::{}) \
                   ORDER BY {id} LIMIT $4) page",
            table.id_type()
        ));
        let scan = &scan;
        let mut after: Option<String> = None;
        loop {
            let cursor = after.as_deref();
            let (last, read, hits): (Option<String>, i64, Vec<String>) = self
                .execute_with_retries(|_| async move {
                    let (mut tx, _) = self.begin_read_tx().await?;
                    let page = stmt::query_as(scan)
                        .bind(&erasure.realm_id)
                        .bind(&erasure.account_id)
                        .bind(cursor)
                        .bind(SCAN_BATCH)
                        .fetch_one(&mut *tx)
                        .await?;
                    tx.commit().await?;
                    Ok(page)
                })
                .await?;
            let hits = &hits;
            if !hits.is_empty() {
                self.execute_with_retries(|_| async move {
                    let (mut tx, _) = self.begin_tx().await?;
                    self.rewrite_rows_in_tx(&mut tx, table, erasure, hits)
                        .await?;
                    tx.commit().await?;
                    Ok(())
                })
                .await?;
            }
            if read < SCAN_BATCH {
                return Ok(());
            }
            after = last;
        }
    }

    async fn rewrite_rows_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table: QuotingTable,
        erasure: &Erasure,
        ids: &[String],
    ) -> TxResult<()> {
        let statements: &[&str] = match table {
            QuotingTable::Responses => &["UPDATE {{S}}.idempotency_keys \
                 SET response_json = {{S}}.replace_account_fields(response_json, $2, $3) \
                 WHERE realm_id = $1 AND idempotency_key = ANY($4) AND $5::TEXT IS NOT NULL"],
            QuotingTable::Rejections => &[
                "UPDATE {{S}}.rejected_attempts \
                 SET actor_account_id = CASE WHEN actor_account_id = $2 THEN $5 ELSE actor_account_id END, \
                     entity_id = CASE WHEN entity_type = 'account' AND entity_id = $2 THEN $5 ELSE entity_id END, \
                     details = {{S}}.replace_account_fields(details, $2, $3) \
                 WHERE realm_id = $1 AND attempt_id = ANY($4::UUID[])",
                // "<initiator> or <counterparty>" is rebuilt from the trade it refers to, because
                // an id may itself contain " or ".
                "UPDATE {{S}}.rejected_attempts r \
                 SET details = jsonb_set(r.details, '{expected_account}', to_jsonb(t.new_pair)) \
                 FROM (SELECT trade_id::TEXT AS trade_id, \
                              CASE WHEN initiator_account_id = $3 THEN $2 ELSE initiator_account_id END || ' or ' || \
                              CASE WHEN counterparty_account_id = $3 THEN $2 ELSE counterparty_account_id END AS old_pair, \
                              initiator_account_id || ' or ' || counterparty_account_id AS new_pair \
                       FROM {{S}}.trade_sessions \
                       WHERE realm_id = $1 AND (initiator_account_id = $3 OR counterparty_account_id = $3)) t \
                 WHERE r.realm_id = $1 AND r.attempt_id = ANY($4::UUID[]) \
                   AND r.error_code = 'UnauthorizedOwner' AND $5::TEXT IS NOT NULL \
                   AND r.details ->> 'entity_id' = t.trade_id \
                   AND r.details ->> 'expected_account' = t.old_pair",
            ],
        };
        for sql in statements {
            stmt::query(&self.sql(sql))
                .bind(&erasure.realm_id)
                .bind(&erasure.account_id)
                .bind(erasure.alias())
                .bind(ids)
                .bind(erasure.subject_id.to_string())
                .execute(&mut **tx)
                .await?;
        }
        Ok(())
    }

    /// Completes erasures that were interrupted, adding each to `completed`. One that fails
    /// does not stop the others.
    pub(crate) async fn finish_pending_erasures(&self, completed: &mut u64) -> Result<()> {
        let mut first_error = None;
        for erasure in self.pending_erasures(None, None).await? {
            match self.finish_erasure(&erasure).await {
                Ok(()) => *completed += 1,
                Err(error) => {
                    tracing::error!(subject_id = %erasure.subject_id, error = %error, "could not finish an erasure");
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Unfinished erasures, all of them or those of one account id or subject.
    async fn pending_erasures(
        &self,
        realm_id: Option<&RealmId>,
        account_id: Option<&AccountId>,
    ) -> Result<Vec<Erasure>> {
        self.execute_with_retries(|_| async move {
            let (mut tx, _) = self.begin_read_tx().await?;
            let rows = stmt::query(&self.sql(
                "SELECT subject_id, realm_id, external_account_id, started_at \
                 FROM {{S}}.pending_erasures \
                 WHERE ($1::TEXT IS NULL OR realm_id = $1) \
                   AND ($2::TEXT IS NULL OR $2 IN (external_account_id, 'erased:' || subject_id)) \
                 ORDER BY started_at",
            ))
            .bind(realm_id.map(RealmId::as_str))
            .bind(account_id.map(AccountId::as_str))
            .fetch_all(&mut *tx)
            .await?;
            tx.commit().await?;
            rows.iter()
                .map(|r| {
                    Ok(Erasure {
                        subject_id: SubjectId::from_uuid(r.try_get("subject_id")?),
                        realm_id: r.try_get("realm_id")?,
                        account_id: r.try_get("external_account_id")?,
                        erased_at: r.try_get("started_at")?,
                    })
                })
                .collect()
        })
        .await
    }
}

/// An erasure whose live rows and identity are renamed.
#[derive(Debug, Clone)]
struct Erasure {
    subject_id: SubjectId,
    realm_id: String,
    /// The external id being erased.
    account_id: String,
    erased_at: DateTime<Utc>,
}

impl Erasure {
    fn alias(&self) -> String {
        format!("{ERASED_ACCOUNT_PREFIX}{}", self.subject_id)
    }
}

/// Tables that quote account ids nothing acts on.
#[derive(Debug, Clone, Copy)]
enum QuotingTable {
    Responses,
    Rejections,
}

impl QuotingTable {
    const fn name_and_id(self) -> (&'static str, &'static str) {
        match self {
            Self::Responses => ("idempotency_keys", "idempotency_key"),
            Self::Rejections => ("rejected_attempts", "attempt_id"),
        }
    }

    const fn id_type(self) -> &'static str {
        match self {
            Self::Responses => "TEXT",
            Self::Rejections => "UUID",
        }
    }

    const fn id_array(self) -> &'static str {
        match self {
            Self::Responses => "TEXT[]",
            Self::Rejections => "UUID[]",
        }
    }
}

/// What the first part of an erasure found.
enum Started {
    /// Live rows and identity are renamed; quotations remain.
    Renamed(Erasure),
    /// The caller passed the alias of a player erased before.
    AlreadyErased(SubjectId, Option<DateTime<Utc>>),
    NotFound,
}

impl AdminOps<'_> {
    /// Erases a player's external account id (GDPR Art. 17) from every table of the schema.
    ///
    /// The id is replaced by `erased:<subject id>` in identities, items, trades, auctions, IAP
    /// grants, and quarantine, all at once in one short transaction. Items, currency, open
    /// trades, and listings stay where they are and settle normally, under that alias. Cached
    /// responses and rejected attempts are rewritten right after, in small batches that hold up
    /// nobody. The immutable ledger and event log only ever contained the opaque subject id. An
    /// account later registered under the same external id starts from nothing.
    ///
    /// `erasure_pending` is `true` in the result when the second part could not be completed.
    /// The player is erased then as far as the game is concerned, and `maintain_singleton`
    /// finishes the rest; so does calling this again. The same applies when the process stops
    /// in between.
    ///
    /// Stop the player's traffic first: a request that arrives after the erasure registers the
    /// id again. Text supplied by the host, such as item metadata, character ids, idempotency
    /// keys, and the reasons operators enter, is not searched.
    ///
    /// Repeating a completed call changes nothing and returns `NotFound`, as nothing is left
    /// that would show the id ever existed. Given the alias itself, it returns the erased
    /// identity. Ids erased before schema version 6 may still be present in live tables;
    /// calling this again for them completes the erasure.
    ///
    /// # Errors
    /// `NotFound` when nothing is stored under `account_id`; `Busy`, with nothing changed, when
    /// the player's rows stay locked by other operations.
    pub async fn anonymize_subject(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        account_id: &AccountId,
    ) -> Result<SubjectIdentity> {
        let corr = self.engine.new_correlation_id();
        let began = std::time::Instant::now();
        let started = loop {
            let started = self
                .engine
                .execute_with_retries(|_| self.start_erasure(ctx, realm_id, account_id, corr))
                .await;
            match started {
                Err(error) if error.is_retryable() && began.elapsed() < PATIENCE => {
                    let pause = rand::rng().random_range(20..=150);
                    tokio::time::sleep(std::time::Duration::from_millis(pause)).await;
                }
                other => break other?,
            }
        };

        // Whatever an earlier call left behind under this id is finished as well.
        let mut pending = self
            .engine
            .pending_erasures(Some(realm_id), Some(account_id))
            .await
            .unwrap_or_default();
        let (subject_id, anonymized_at) = match started {
            Started::Renamed(erasure) => {
                let found = (erasure.subject_id, Some(erasure.erased_at));
                if !pending.iter().any(|p| p.subject_id == erasure.subject_id) {
                    pending.push(erasure);
                }
                found
            }
            Started::AlreadyErased(subject_id, at) => (subject_id, at),
            Started::NotFound => match pending.last() {
                Some(earlier) => (earlier.subject_id, Some(earlier.erased_at)),
                None => {
                    return Err(EconomyError::NotFound {
                        entity_type: "subject".to_string(),
                        entity_id: account_id.to_string(),
                    });
                }
            },
        };
        let mut erasure_pending = false;
        for erasure in &pending {
            if let Err(error) = self.engine.finish_erasure(erasure).await {
                tracing::warn!(subject_id = %erasure.subject_id, error = %error, "erasure is not complete yet; maintenance will finish it");
                erasure_pending = true;
            }
        }
        Ok(SubjectIdentity {
            subject_id,
            realm_id: realm_id.clone(),
            external_account_id: None,
            anonymized_at,
            erasure_pending,
        })
    }

    async fn start_erasure(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        account_id: &AccountId,
        corr: CorrelationId,
    ) -> TxResult<Started> {
        let engine = self.engine;
        let (mut tx, now) = engine.begin_tx().await?;
        engine.set_lock_timeout(&mut tx, LOCK_WAIT_MS).await?;
        // Not locked yet: everybody else locks identities after the rows that name them.
        let row = stmt::query(&engine.sql(
            "SELECT subject_id, anonymized_at FROM {{S}}.subject_identities \
             WHERE realm_id = $1 AND external_account_id = $2",
        ))
        .bind(realm_id.as_str())
        .bind(account_id.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        let subject_id = match row {
            Some(row) => {
                let subject_id = SubjectId::from_uuid(row.try_get("subject_id")?);
                if is_erased_alias(account_id.as_str()) {
                    let erased_at = row.try_get("anonymized_at")?;
                    tx.commit().await?;
                    return Ok(Started::AlreadyErased(subject_id, erased_at));
                }
                subject_id
            }
            None if engine
                .has_unlinked_rows_in_tx(&mut tx, realm_id, account_id)
                .await? =>
            {
                engine
                    .ensure_subject_in_tx(&mut tx, realm_id, account_id, now)
                    .await?
            }
            None => {
                tx.commit().await?;
                return Ok(Started::NotFound);
            }
        };
        let erasure = Erasure {
            subject_id,
            realm_id: realm_id.to_string(),
            account_id: account_id.to_string(),
            erased_at: now,
        };

        engine.rename_live_rows_in_tx(&mut tx, &erasure).await?;
        // Waits for transactions that name the player; see ensure_subject_in_tx.
        let renamed = stmt::query(&engine.sql(
            "UPDATE {{S}}.subject_identities SET external_account_id = $3, anonymized_at = $4 \
             WHERE subject_id = $1 AND external_account_id = $2",
        ))
        .bind(subject_id.as_uuid())
        .bind(account_id.as_str())
        .bind(erasure.alias())
        .bind(now)
        .execute(&mut *tx)
        .await?;
        if renamed.rows_affected() == 0 {
            return Err(TxFailure::Retryable(
                "the player was erased by somebody else".to_string(),
            ));
        }
        // Such a transaction may have given the player something after it was looked for above.
        while engine.rename_live_rows_in_tx(&mut tx, &erasure).await? {}

        stmt::query(&engine.sql(
            "INSERT INTO {{S}}.pending_erasures \
             (subject_id, realm_id, external_account_id, started_at) VALUES ($1, $2, $3, $4)",
        ))
        .bind(subject_id.as_uuid())
        .bind(realm_id.as_str())
        .bind(account_id.as_str())
        .bind(now)
        .execute(&mut *tx)
        .await?;
        engine
            .append_event_in_tx(
                &mut tx,
                realm_id,
                TxId::new_v7(now),
                corr,
                None,
                None,
                Some(ctx.operator_id.as_str()),
                None,
                EventSource::GmCli,
                EventType::SubjectAnonymized,
                Some(&ctx.reason),
                None,
                Some(json!({ "subject_id": subject_id, "anonymized_at": now })),
                &[EntityRef::new(EntityType::Account, subject_id.to_string())],
                now,
            )
            .await?;
        tx.commit().await?;
        Ok(Started::Renamed(erasure))
    }
}
