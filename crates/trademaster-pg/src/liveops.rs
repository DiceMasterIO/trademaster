//! LiveOps administration primitives:
//! - External IAP currency grant tracking & chargeback clawbacks (with optional debt & auto-quarantine)

use crate::admin::AdminOps;
use crate::internal::{IdempotencyClaim, TxFailure};
use crate::player::PgCurrencyTransferResult;
use crate::stmt;
use chrono::{DateTime, Utc};
use rand::Rng;
use serde_json::json;
use sqlx::Row;
use std::str::FromStr;
use trademaster_domain::{
    AccountId, AdminContext, CharacterId, ChargebackResult, CurrencyBucket, CurrencyId,
    CurrencyPosting, EconomyError, EntityRef, EntityType, EventSource, EventType, IdempotencyKey,
    ProviderTxId, RealmId, Result, SubjectId, TxId, canonical_request_hash,
    player_currency_account_key, system_sink_stripe,
};

impl AdminOps<'_> {
    /// Grants currency linked to an external IAP `provider_tx_id` (Steam, Apple, Stripe)
    /// so future chargebacks or refunds can be clawed back idempotently.
    #[allow(clippy::too_many_arguments)]
    pub async fn grant_currency_with_provider(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        provider_tx_id: &ProviderTxId,
        account_id: &AccountId,
        character_id: Option<&CharacterId>,
        currency_id: &CurrencyId,
        bucket: CurrencyBucket,
        expires_at: Option<DateTime<Utc>>,
        amount: i64,
        idempotency_key: &IdempotencyKey,
    ) -> Result<PgCurrencyTransferResult> {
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
        let req_hash = canonical_request_hash(
            "admin_grant_currency_with_provider",
            &json!({
                "realm_id": realm_id, "provider_tx_id": provider_tx_id, "account_id": account_id,
                "character_id": character_id, "currency_id": currency_id, "bucket": bucket,
                "expires_at": expires_at, "amount": amount
            }),
        )?;
        let corr = self.engine.new_correlation_id();

        self.engine
            .execute_promptly(|_| {
                let req_hash = req_hash.clone();
                async move {
                    let (mut tx, now) = self.engine.begin_tx().await?;
                    if let IdempotencyClaim::Replay(cached) = self
                        .engine
                        .claim_idempotency::<PgCurrencyTransferResult>(
                            &mut tx,
                            realm_id,
                            idempotency_key,
                            &req_hash,
                            now,
                        )
                        .await?
                    {
                        tx.commit().await?;
                        return Ok(cached);
                    }

                    // Ensure provider_tx_id is not duplicated across different idempotency keys.
                    let existing_iap = self.engine.sql(
                        "SELECT tx_id FROM {{S}}.iap_currency_grants \
                         WHERE realm_id = $1 AND provider_tx_id = $2",
                    );
                    if stmt::query(&existing_iap)
                        .bind(realm_id.as_str())
                        .bind(provider_tx_id.as_str())
                        .fetch_optional(&mut *tx)
                        .await?
                        .is_some()
                    {
                        return Err(TxFailure::Domain(EconomyError::IdempotencyConflict {
                            key: provider_tx_id.to_string(),
                        }));
                    }

                    let subj = self
                        .engine
                        .ensure_subject_in_tx(&mut tx, realm_id, account_id, now)
                        .await?;
                    let owner_str = subj.to_string();

                    let stripe_seed: u64 = rand::rng().random();
                    let sink_key = system_sink_stripe(realm_id, "mint", currency_id, stripe_seed);
                    self.engine
                        .ensure_currency_account_in_tx(
                            &mut tx,
                            &sink_key,
                            realm_id,
                            "system",
                            None,
                            currency_id,
                            CurrencyBucket::Free,
                            None,
                            true,
                        )
                        .await?;

                    let player_key = player_currency_account_key(
                        realm_id,
                        &owner_str,
                        character_id,
                        currency_id,
                        bucket,
                        expires_at,
                    );
                    self.engine
                        .ensure_currency_account_in_tx(
                            &mut tx,
                            &player_key,
                            realm_id,
                            &owner_str,
                            character_id,
                            currency_id,
                            bucket,
                            expires_at,
                            false,
                        )
                        .await?;

                    let tx_id = TxId::new_v7(now);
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
                        .apply_postings_in_tx(&mut tx, realm_id, currency_id, tx_id, &postings, now)
                        .await?;

                    let ins_iap = self.engine.sql(
                        "INSERT INTO {{S}}.iap_currency_grants \
                         (realm_id, provider_tx_id, tx_id, subject_id, account_id, character_id, \
                          currency_id, bucket, expires_at, amount, granted_at, clawed_back_at) \
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, NULL)",
                    );
                    stmt::query(&ins_iap)
                        .bind(realm_id.as_str())
                        .bind(provider_tx_id.as_str())
                        .bind(tx_id.as_uuid())
                        .bind(subj.as_uuid())
                        .bind(account_id.as_str())
                        .bind(character_id.map(CharacterId::as_str))
                        .bind(currency_id.as_str())
                        .bind(bucket.as_str())
                        .bind(expires_at)
                        .bind(amount)
                        .bind(now)
                        .execute(&mut *tx)
                        .await?;

                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(ctx.operator_id.as_str()),
                            None,
                            EventSource::GmCli,
                            EventType::CurrencyGranted,
                            Some(&ctx.reason),
                            None,
                            Some(json!({
                                "provider_tx_id": provider_tx_id,
                                "subject_id": subj,
                                "currency_id": currency_id,
                                "bucket": bucket,
                                "expires_at": expires_at,
                                "amount": amount,
                                "postings": &postings,
                            })),
                            &[EntityRef::new(EntityType::Account, owner_str)],
                            now,
                        )
                        .await?;

                    let res = PgCurrencyTransferResult { tx_id, postings };
                    self.engine
                        .complete_idempotency(&mut tx, realm_id, idempotency_key, &res)
                        .await?;
                    tx.commit().await?;
                    Ok(res)
                }
            })
            .await
    }

    /// Executes an audited IAP chargeback clawback by `provider_tx_id`, debiting the granted
    /// amount (permitting negative debt if already spent) and optionally auto-quarantining the account.
    pub async fn execute_chargeback_clawback(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        provider_tx_id: &ProviderTxId,
        auto_quarantine: bool,
        idempotency_key: &IdempotencyKey,
    ) -> Result<ChargebackResult> {
        let req_hash = canonical_request_hash(
            "admin_chargeback_clawback",
            &json!({
                "realm_id": realm_id,
                "provider_tx_id": provider_tx_id,
                "auto_quarantine": auto_quarantine
            }),
        )?;
        let corr = self.engine.new_correlation_id();

        self.engine
            .execute_promptly(|_| {
                let req_hash = req_hash.clone();
                async move {
                    let (mut tx, now) = self.engine.begin_tx().await?;
                    if let IdempotencyClaim::Replay(cached) = self
                        .engine
                        .claim_idempotency::<ChargebackResult>(
                            &mut tx,
                            realm_id,
                            idempotency_key,
                            &req_hash,
                            now,
                        )
                        .await?
                    {
                        tx.commit().await?;
                        return Ok(cached);
                    }

                    let sel = self.engine.sql(
                        "SELECT subject_id, account_id, character_id, currency_id, bucket, \
                                expires_at, amount, clawed_back_at \
                         FROM {{S}}.iap_currency_grants \
                         WHERE realm_id = $1 AND provider_tx_id = $2 \
                         FOR UPDATE",
                    );
                    let row = stmt::query(&sel)
                        .bind(realm_id.as_str())
                        .bind(provider_tx_id.as_str())
                        .fetch_optional(&mut *tx)
                        .await?
                        .ok_or_else(|| EconomyError::NotFound {
                            entity_type: "iap_grant".to_string(),
                            entity_id: provider_tx_id.to_string(),
                        })?;

                    let clawed_at: Option<DateTime<Utc>> = row.try_get("clawed_back_at")?;
                    if clawed_at.is_some() {
                        return Err(TxFailure::Domain(EconomyError::AlreadyClawedBack {
                            provider_tx_id: provider_tx_id.to_string(),
                        }));
                    }

                    let subject_id = SubjectId::from_uuid(row.try_get("subject_id")?);
                    let ext_account: Option<String> = row.try_get("account_id")?;
                    let char_opt: Option<String> = row.try_get("character_id")?;
                    let character_id = char_opt.map(CharacterId::from_stored).transpose()?;
                    let currency_id = CurrencyId::from_stored(row.try_get::<String, _>("currency_id")?)?;
                    let bucket = CurrencyBucket::from_str(&row.try_get::<String, _>("bucket")?)?;
                    let expires_at: Option<DateTime<Utc>> = row.try_get("expires_at")?;
                    let amount: i64 = row.try_get("amount")?;

                    let owner_str = subject_id.to_string();
                    let player_key = player_currency_account_key(
                        realm_id,
                        &owner_str,
                        character_id.as_ref(),
                        &currency_id,
                        bucket,
                        expires_at,
                    );
                    self.engine
                        .ensure_currency_account_in_tx(
                            &mut tx,
                            &player_key,
                            realm_id,
                            &owner_str,
                            character_id.as_ref(),
                            &currency_id,
                            bucket,
                            expires_at,
                            true,
                        )
                        .await?;

                    let sink_key = system_sink_stripe(
                        realm_id,
                        "chargeback",
                        &currency_id,
                        rand::rng().random(),
                    );
                    self.engine
                        .ensure_currency_account_in_tx(
                            &mut tx,
                            &sink_key,
                            realm_id,
                            "system",
                            None,
                            &currency_id,
                            CurrencyBucket::Free,
                            None,
                            true,
                        )
                        .await?;

                    let keys = [player_key.as_str(), sink_key.as_str()];
                    let mut accounts = self
                        .engine
                        .load_accounts_with_promos_in_tx(&mut tx, &keys, true)
                        .await?;
                    let mut buckets = self
                        .engine
                        .promo_buckets_in_tx(&mut tx, &keys[..1], &accounts)
                        .await?;
                    let mut postings = buckets.collect(&player_key, amount, now);
                    self.engine
                        .remember_origins_in_tx(&mut tx, &buckets.take_replaced())
                        .await?;
                    postings.push(CurrencyPosting {
                        account_key: sink_key.clone(),
                        delta: amount,
                    });

                    // What is not there any more becomes debt.
                    stmt::query(&self.engine.sql(
                        "UPDATE {{S}}.currency_accounts SET allow_negative = TRUE WHERE account_key = $1",
                    ))
                    .bind(&player_key)
                    .execute(&mut *tx)
                    .await?;
                    if let Some(account) = accounts.get_mut(&player_key) {
                        account.allow_negative = true;
                    }
                    let tx_id = TxId::new_v7(now);
                    self.engine
                        .apply_postings_on_locked_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            &[(currency_id.clone(), postings.clone())],
                            &accounts,
                            now,
                        )
                        .await?;
                    let taken: i64 = (postings.iter())
                        .filter(|p| p.account_key == player_key)
                        .map(|p| p.delta)
                        .sum();
                    let resulting_balance =
                        accounts.get(&player_key).map_or(0, |a| a.balance) + taken;

                    let mark_sql = self.engine.sql(
                        "UPDATE {{S}}.iap_currency_grants SET clawed_back_at = $3 \
                         WHERE realm_id = $1 AND provider_tx_id = $2",
                    );
                    stmt::query(&mark_sql)
                        .bind(realm_id.as_str())
                        .bind(provider_tx_id.as_str())
                        .bind(now)
                        .execute(&mut *tx)
                        .await?;

                    let mut quarantined = false;
                    if auto_quarantine && let Some(ext) = ext_account {
                        let q_sql = self.engine.sql(
                            "INSERT INTO {{S}}.quarantined_accounts (realm_id, account_id, reason, quarantined_at) \
                             VALUES ($1, $2, $3, $4) \
                             ON CONFLICT (realm_id, account_id) DO UPDATE \
                             SET reason = EXCLUDED.reason, quarantined_at = EXCLUDED.quarantined_at",
                        );
                        stmt::query(&q_sql)
                            .bind(realm_id.as_str())
                            .bind(&ext)
                            .bind(&ctx.reason)
                            .bind(now)
                            .execute(&mut *tx)
                            .await?;
                        quarantined = true;
                    }

                    self.engine
                        .append_event_in_tx(
                            &mut tx,
                            realm_id,
                            tx_id,
                            corr,
                            None,
                            Some(idempotency_key),
                            Some(ctx.operator_id.as_str()),
                            None,
                            EventSource::GmCli,
                            EventType::ChargebackClawback,
                            Some(&ctx.reason),
                            None,
                            Some(json!({
                                "provider_tx_id": provider_tx_id,
                                "subject_id": subject_id,
                                "currency_id": &currency_id,
                                "clawed_back_amount": amount,
                                "resulting_balance": resulting_balance,
                                "account_quarantined": quarantined,
                                "postings": &postings,
                            })),
                            &[EntityRef::new(EntityType::Account, owner_str)],
                            now,
                        )
                        .await?;

                    let result = ChargebackResult {
                        provider_tx_id: provider_tx_id.clone(),
                        tx_id,
                        subject_id,
                        currency_id,
                        clawed_back_amount: amount,
                        resulting_balance,
                        account_quarantined: quarantined,
                        postings,
                    };
                    self.engine
                        .complete_idempotency(&mut tx, realm_id, idempotency_key, &result)
                        .await?;
                    tx.commit().await?;
                    Ok(result)
                }
            })
            .await
    }
}
