//! Market-wide price resets, and the mitigations `trademaster-risk` applies inside its own
//! transaction so a flag never claims something that did not happen.

use crate::PgEconomy;
use crate::admin::AdminOps;
use crate::auction::HoldChange;
use crate::internal::{TxFailure, TxResult};
use crate::stmt;
use chrono::{DateTime, Duration, Utc};
use serde_json::json;
use sqlx::{Postgres, Row, Transaction};
use trademaster_domain::{
    AccountId, AdminContext, EconomyError, EntityRef, EntityType, EventSource, EventType,
    ListingId, MAX_CONFIG_DURATION_DAYS, RealmId, Result, SubjectId, TemplateId, TxId,
};

/// What an automatic payout hold achieved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayoutHoldOutcome {
    /// The payout is held at least until the requested time.
    Held,
    /// Nothing to hold: the seller was paid already, or the listing closed without a sale.
    AlreadySettled,
    /// The listing does not exist.
    NotFound,
}

/// What an automatic quarantine achieved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuarantineOutcome {
    /// The account is quarantined now.
    Quarantined,
    /// It was quarantined before; the existing reason was kept.
    AlreadyQuarantined,
    /// The player was erased, so nobody can use the account any more.
    ErasedAccount,
    /// No such subject.
    UnknownAccount,
}

impl PgEconomy {
    /// [`AdminOps::extend_auction_payout_hold`] inside the caller's transaction, telling apart
    /// the reasons for which there is nothing to hold.
    #[doc(hidden)]
    pub async fn extend_payout_hold_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: &AdminContext,
        realm_id: &RealmId,
        listing_id: ListingId,
        hold_until: DateTime<Utc>,
    ) -> TxResult<PayoutHoldOutcome> {
        let corr = self.new_correlation_id();
        let extend = HoldChange::Extend(EventSource::RiskEngine);
        match self
            .change_payout_hold_in_tx(tx, ctx, realm_id, listing_id, hold_until, extend, corr)
            .await
        {
            Ok(_) => Ok(PayoutHoldOutcome::Held),
            Err(TxFailure::Domain(EconomyError::NotFound { .. })) => {
                Ok(PayoutHoldOutcome::NotFound)
            }
            Err(TxFailure::Domain(EconomyError::InvalidAuctionState { .. })) => {
                Ok(PayoutHoldOutcome::AlreadySettled)
            }
            Err(err) => Err(err),
        }
    }

    /// Quarantines the account behind `subject_id` unless it already is quarantined.
    #[doc(hidden)]
    pub async fn quarantine_subject_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        ctx: &AdminContext,
        realm_id: &RealmId,
        subject_id: SubjectId,
        now: DateTime<Utc>,
    ) -> TxResult<QuarantineOutcome> {
        // The lock waits for a concurrent erasure, and makes a later one wait and then rename
        // the row written here. Either way the erased account id does not stay behind.
        let row = stmt::query(&self.sql(
            "SELECT external_account_id, anonymized_at FROM {{S}}.subject_identities \
             WHERE realm_id = $1 AND subject_id = $2 FOR KEY SHARE",
        ))
        .bind(realm_id.as_str())
        .bind(subject_id.as_uuid())
        .fetch_optional(&mut **tx)
        .await?;
        let Some(row) = row else {
            return Ok(QuarantineOutcome::UnknownAccount);
        };
        let account: Option<String> = row.try_get("external_account_id")?;
        let erased_at: Option<DateTime<Utc>> = row.try_get("anonymized_at")?;
        let (Some(account), None) = (account, erased_at) else {
            return Ok(QuarantineOutcome::ErasedAccount);
        };
        // One with surrounding whitespace, which only 1.0.0 could store, can no longer act. Leaving
        // the whitespace out would freeze another player.
        let Ok(account) = AccountId::new(account) else {
            return Ok(QuarantineOutcome::UnknownAccount);
        };
        let inserted = stmt::query(&self.sql(
            "INSERT INTO {{S}}.quarantined_accounts (realm_id, account_id, reason, quarantined_at) \
             VALUES ($1, $2, $3, $4) ON CONFLICT (realm_id, account_id) DO NOTHING",
        ))
        .bind(realm_id.as_str())
        .bind(account.as_str())
        .bind(&ctx.reason)
        .bind(now)
        .execute(&mut **tx)
        .await?
        .rows_affected();
        if inserted == 0 {
            return Ok(QuarantineOutcome::AlreadyQuarantined);
        }
        self.append_event_in_tx(
            tx,
            realm_id,
            TxId::new_v7(now),
            self.new_correlation_id(),
            None,
            None,
            Some(ctx.operator_id.as_str()),
            None,
            EventSource::RiskEngine,
            EventType::AccountQuarantined,
            Some(&ctx.reason),
            None,
            Some(json!({ "subject_id": subject_id, "quarantined": true })),
            &[EntityRef::new(EntityType::Account, subject_id.to_string())],
            now,
        )
        .await?;
        Ok(QuarantineOutcome::Quarantined)
    }
}

impl AdminOps<'_> {
    /// Patch-day hook: forgets the prices of `template_ids` in every bucket and currency and
    /// leaves them unpriced until `now + discovery_window`, so price rules do not misfire after
    /// balance changes or seasonal events. Sales from before the reset never count again, also
    /// after the window ended.
    ///
    /// Returns how many existing baselines were cleared. A repeated reset starts over.
    pub async fn reset_market_baseline(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        template_ids: &[TemplateId],
        discovery_window: Duration,
    ) -> Result<u64> {
        if template_ids.is_empty() {
            return Err(EconomyError::InvalidInput {
                field: "template_ids".to_string(),
                reason: "must supply at least one template_id".to_string(),
            });
        }
        if discovery_window < Duration::zero()
            || discovery_window > Duration::days(MAX_CONFIG_DURATION_DAYS)
        {
            return Err(EconomyError::InvalidInput {
                field: "discovery_window".to_string(),
                reason: format!("must be between 0 and {MAX_CONFIG_DURATION_DAYS} days"),
            });
        }
        let mut templates: Vec<&str> = template_ids.iter().map(TemplateId::as_str).collect();
        templates.sort_unstable();
        templates.dedup();
        let templates = &templates;
        let corr = self.engine.new_correlation_id();
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_tx().await?;
                let discovery_until =
                    now.checked_add_signed(discovery_window).ok_or_else(|| {
                        EconomyError::InvalidInput {
                            field: "discovery_window".to_string(),
                            reason: "ends outside the representable time range".to_string(),
                        }
                    })?;
                stmt::query(&self.engine.sql(
                    "INSERT INTO {{S}}.market_resets (realm_id, template_id, reset_at, discovery_until) \
                     SELECT $1, t, $3, $4 FROM UNNEST($2::TEXT[]) WITH ORDINALITY AS u(t, n) ORDER BY n \
                     ON CONFLICT (realm_id, template_id) DO UPDATE \
                     SET reset_at = EXCLUDED.reset_at, discovery_until = EXCLUDED.discovery_until",
                ))
                .bind(realm_id.as_str())
                .bind(templates)
                .bind(now)
                .bind(discovery_until)
                .execute(&mut *tx)
                .await?;

                // Readers already ignore these rows through market_resets; clearing them keeps
                // the table honest for anyone who queries it directly.
                let updated = stmt::query(&self.engine.sql(
                    "WITH mine AS MATERIALIZED ( \
                         SELECT realm_id, template_id, valuation_bucket, currency_id \
                         FROM {{S}}.market_price_baselines \
                         WHERE realm_id = $1 AND template_id = ANY($2) \
                         ORDER BY realm_id, template_id, valuation_bucket, currency_id FOR UPDATE) \
                     UPDATE {{S}}.market_price_baselines b \
                     SET short_median_price = NULL, short_sample_size = 0, short_unique_buyers = 0, \
                         med_median_price = NULL, med_sample_size = 0, med_unique_buyers = 0, \
                         confidence_level = 'unpriced', discovery_until = $4, updated_at = $3, \
                         reset_at = $3 \
                     FROM mine m \
                     WHERE (b.realm_id, b.template_id, b.valuation_bucket, b.currency_id) \
                         = (m.realm_id, m.template_id, m.valuation_bucket, m.currency_id)",
                ))
                .bind(realm_id.as_str())
                .bind(templates)
                .bind(now)
                .bind(discovery_until)
                .execute(&mut *tx)
                .await?
                .rows_affected();

                let refs: Vec<EntityRef> = template_ids
                    .iter()
                    .map(|t| EntityRef::new(EntityType::Template, t.to_string()))
                    .collect();
                self.engine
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
                        EventType::MarketBaselineReset,
                        Some(&ctx.reason),
                        None,
                        Some(json!({
                            "template_ids": template_ids,
                            "discovery_until": discovery_until,
                        })),
                        &refs,
                        now,
                    )
                    .await?;
                tx.commit().await?;
                Ok(updated)
            })
            .await
    }
}
