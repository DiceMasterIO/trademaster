//! Raising risk flags with their mitigation, and GM triage.

use crate::engine::{RiskEngine, map_err};
use crate::graph::GRAPH_WINDOW;
use crate::rules::{RiskAction, RiskEvaluation, RiskFlag, RiskFlagStatus, RiskSeverity};
use chrono::{DateTime, Duration, Utc};
use serde_json::{Value, json};
use sqlx::postgres::PgRow;
use sqlx::{Postgres, Row, Transaction};
use std::collections::BTreeSet;
use std::str::FromStr;
use trademaster_domain::{
    AdminContext, CorrelationId, EconomyError, EntityRef, EntityType, EventSource, EventType,
    FlagId, ListingId, OperatorId, RealmId, Result, SubjectId, TxId,
};
use trademaster_pg::migrate::advisory_lock_key;
use trademaster_pg::{PayoutHoldOutcome, QuarantineOutcome, TxResult, stmt};
use uuid::Uuid;

const FLAG_COLUMNS: &str = "flag_id, realm_id, subject_type, subject_id, involved_accounts, score, \
                            severity, rule_ids, evidence_json, status, action_taken, created_at, \
                            event_count, last_event_at, resolved_at, resolved_by";

/// A rule evaluation about to become a flag.
pub(crate) struct Finding<'a> {
    pub realm_id: &'a RealmId,
    pub source_outbox_id: Uuid,
    pub occurred_at: DateTime<Utc>,
    /// What the finding is about. Findings with the same key are collected on one flag.
    pub merge_key: Option<String>,
    pub subject_type: &'static str,
    pub subject_id: String,
    pub involved: Vec<String>,
    /// Those of them who did something, as opposed to having something done to them.
    pub accountable: Vec<String>,
    /// Money moved by the event, in the currency of the finding.
    pub amount: i64,
    /// Money the finding is about, including earlier transfers it takes into account.
    pub total: i128,
    pub evaluation: RiskEvaluation,
    /// Sale whose payout a hold would apply to.
    pub listing_id: Option<Uuid>,
}

/// Growth of the largest or total amount since the last announcement that is news.
const NEWSWORTHY_GROWTH: i128 = 5;

/// Money collected on one flag. Kept in its evidence, as text because totals may exceed what
/// JSON readers take for a number.
#[derive(Debug, Default)]
struct Amounts {
    largest: i128,
    total: i128,
    announced_largest: i128,
    announced_total: i128,
}

impl Amounts {
    const FIELDS: [&'static str; 4] = [
        "largest_amount",
        "total_amount",
        "announced_largest_amount",
        "announced_total_amount",
    ];

    fn read(evidence: &Value) -> Self {
        let [largest, total, announced_largest, announced_total] = Self::FIELDS.map(|field| {
            evidence
                .get(field)
                .and_then(Value::as_str)
                .and_then(|text| text.parse().ok())
                .unwrap_or(0)
        });
        Self {
            largest,
            total,
            announced_largest,
            announced_total,
        }
    }

    fn write(&self, evidence: &mut Value) {
        let values = [
            self.largest,
            self.total,
            self.announced_largest,
            self.announced_total,
        ];
        if let Some(evidence) = evidence.as_object_mut() {
            for (field, value) in Self::FIELDS.into_iter().zip(values) {
                evidence.insert(field.to_string(), json!(value.to_string()));
            }
        }
    }

    fn outgrew_announcement(&self) -> bool {
        let outgrew = |now: i128, then: i128| now > then && now >= then * NEWSWORTHY_GROWTH;
        outgrew(self.largest, self.announced_largest) || outgrew(self.total, self.announced_total)
    }

    fn announce(&mut self) {
        self.announced_largest = self.largest;
        self.announced_total = self.total;
    }
}

impl RiskEngine {
    /// Collects the event on an unresolved flag for the same matter, or raises a new flag with
    /// what the mitigation achieved. Returns the flag when it is new, became more severe, or
    /// is about much more money than announced.
    pub(crate) async fn raise_flag(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        consumer_id: &str,
        finding: Finding<'_>,
        severity: RiskSeverity,
    ) -> TxResult<Option<RiskFlag>> {
        if let Some(key) = &finding.merge_key {
            // A retried dead letter may be evaluated while the consumer works.
            stmt::query("SELECT pg_advisory_xact_lock($1)")
                .bind(advisory_lock_key(
                    &self.economy.config().schema,
                    &format!("risk_flag:{consumer_id}:{}:{key}", finding.realm_id),
                ))
                .execute(&mut **tx)
                .await?;
        }
        // The outbox may deliver an event again after a restore into another server.
        let known: bool = stmt::query_scalar(&self.sql(
            "SELECT EXISTS (SELECT 1 FROM {{S}}.risk_flag_events \
             WHERE source_outbox_id = $1 AND subject_type = $2 AND consumer_id = $3)",
        ))
        .bind(finding.source_outbox_id)
        .bind(finding.subject_type)
        .bind(consumer_id)
        .fetch_one(&mut **tx)
        .await?;
        if known {
            return Ok(None);
        }

        let earlier = match &finding.merge_key {
            Some(key) => {
                self.lock_related_flag(tx, consumer_id, &finding, key)
                    .await?
            }
            None => None,
        };
        match earlier {
            Some(flag) => {
                self.add_to_flag(tx, consumer_id, flag, finding, severity)
                    .await
            }
            None => self
                .create_flag(tx, consumer_id, finding, severity)
                .await
                .map(Some),
        }
    }

    async fn lock_related_flag(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        consumer_id: &str,
        finding: &Finding<'_>,
        key: &str,
    ) -> TxResult<Option<RiskFlag>> {
        let row = stmt::query(&self.sql(&format!(
            "SELECT {FLAG_COLUMNS} FROM {{{{S}}}}.risk_flags \
             WHERE consumer_id = $1 AND merge_key = $2 AND realm_id = $3 \
               AND first_event_at > $4 AND first_event_at < $5 \
               AND status IN ('open', 'investigating') \
             ORDER BY first_event_at DESC LIMIT 1 FOR UPDATE"
        )))
        .bind(consumer_id)
        .bind(key)
        .bind(finding.realm_id.as_str())
        .bind(finding.occurred_at - GRAPH_WINDOW)
        .bind(finding.occurred_at + GRAPH_WINDOW)
        .fetch_optional(&mut **tx)
        .await?;
        Ok(row.as_ref().map(decode_risk_flag).transpose()?)
    }

    /// Mitigation happens again only when the flag becomes more severe, so an operator's
    /// decision about the players stands while the matter stays the same.
    async fn add_to_flag(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        consumer_id: &str,
        mut flag: RiskFlag,
        finding: Finding<'_>,
        severity: RiskSeverity,
    ) -> TxResult<Option<RiskFlag>> {
        let escalated = severity > flag.severity;
        let mut amounts = Amounts::read(&flag.evidence_json);
        amounts.largest = amounts.largest.max(finding.amount.into());
        amounts.total = amounts.total.saturating_add(finding.amount.into());
        // A small bait must not hide what follows it.
        let announce = escalated || amounts.outgrew_announcement();
        if announce {
            amounts.announce();
        }
        let now = self.economy.refresh_now(tx).await?;
        if escalated {
            let done = self
                .apply_mitigation(tx, &finding, flag.flag_id, now)
                .await?;
            let mut actions: Vec<&str> = flag
                .action_taken
                .iter()
                .flat_map(|a| a.split(','))
                .filter(|a| *a != RiskAction::None.as_str())
                .collect();
            for action in done.split(',') {
                if !actions.contains(&action) {
                    actions.push(action);
                }
            }
            flag.action_taken = Some(actions.join(","));
            flag.severity = severity;
        }
        for rule in &finding.evaluation.rule_ids {
            if !flag.rule_ids.contains(rule) {
                flag.rule_ids.push(rule.clone());
            }
        }
        for account in &finding.involved {
            if !flag.involved_accounts.contains(account) {
                flag.involved_accounts.push(account.clone());
            }
        }
        if let (Some(known), Some(newer)) = (
            flag.evidence_json.as_object_mut(),
            finding.evaluation.evidence.as_object(),
        ) {
            known.extend(newer.clone());
        }
        amounts.write(&mut flag.evidence_json);
        flag.score = flag.score.max(finding.evaluation.score);
        flag.event_count = flag.event_count.saturating_add(1);
        flag.last_event_at = flag.last_event_at.max(Some(finding.occurred_at));
        stmt::query(&self.sql(
            "UPDATE {{S}}.risk_flags \
             SET score = $2, severity = $3, rule_ids = $4, involved_accounts = $5, \
                 evidence_json = $6, action_taken = $7, event_count = $8, last_event_at = $9 \
             WHERE flag_id = $1",
        ))
        .bind(flag.flag_id.as_uuid())
        .bind(flag.score)
        .bind(flag.severity.as_str())
        .bind(&flag.rule_ids)
        .bind(&flag.involved_accounts)
        .bind(&flag.evidence_json)
        .bind(flag.action_taken.as_deref())
        .bind(flag.event_count)
        .bind(flag.last_event_at)
        .execute(&mut **tx)
        .await?;
        self.record_flag_event(tx, consumer_id, &flag, &finding)
            .await?;
        if !announce {
            return Ok(None);
        }
        self.announce_flag(tx, EventType::RiskFlagEscalated, &flag, &finding, now)
            .await?;
        Ok(Some(flag))
    }

    async fn create_flag(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        consumer_id: &str,
        finding: Finding<'_>,
        severity: RiskSeverity,
    ) -> TxResult<RiskFlag> {
        // Holds run from now, not from before a possible wait for another worker.
        let now = self.economy.refresh_now(tx).await?;
        let flag_id = FlagId::new_v7(now);
        let action_taken = self.apply_mitigation(tx, &finding, flag_id, now).await?;
        let mut evidence = finding.evaluation.evidence.clone();
        if finding.merge_key.is_some() {
            let mut amounts = Amounts {
                largest: finding.amount.into(),
                total: finding.total,
                ..Amounts::default()
            };
            amounts.announce();
            amounts.write(&mut evidence);
        }
        let flag = RiskFlag {
            flag_id,
            realm_id: finding.realm_id.clone(),
            subject_type: finding.subject_type.to_string(),
            subject_id: finding.subject_id.clone(),
            involved_accounts: finding.involved.clone(),
            score: finding.evaluation.score,
            severity,
            rule_ids: finding.evaluation.rule_ids.clone(),
            evidence_json: evidence,
            status: RiskFlagStatus::Open,
            action_taken: Some(action_taken),
            created_at: now,
            event_count: 1,
            last_event_at: Some(finding.occurred_at),
            resolved_at: None,
            resolved_by: None,
        };
        stmt::query(&self.sql(
            "INSERT INTO {{S}}.risk_flags \
             (flag_id, realm_id, subject_type, subject_id, involved_accounts, score, severity, \
              rule_ids, evidence_json, status, action_taken, created_at, consumer_id, merge_key, \
              first_event_at, last_event_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'open', $10, $11, $12, $13, $14, $14)",
        ))
        .bind(flag_id.as_uuid())
        .bind(flag.realm_id.as_str())
        .bind(&flag.subject_type)
        .bind(&flag.subject_id)
        .bind(&flag.involved_accounts)
        .bind(flag.score)
        .bind(severity.as_str())
        .bind(&flag.rule_ids)
        .bind(&flag.evidence_json)
        .bind(flag.action_taken.as_deref())
        .bind(now)
        .bind(consumer_id)
        .bind(finding.merge_key.as_deref())
        .bind(finding.occurred_at)
        .execute(&mut **tx)
        .await?;
        self.record_flag_event(tx, consumer_id, &flag, &finding)
            .await?;
        self.announce_flag(tx, EventType::RiskFlagCreated, &flag, &finding, now)
            .await?;
        Ok(flag)
    }

    async fn record_flag_event(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        consumer_id: &str,
        flag: &RiskFlag,
        finding: &Finding<'_>,
    ) -> TxResult<()> {
        stmt::query(&self.sql(
            "INSERT INTO {{S}}.risk_flag_events \
             (source_outbox_id, subject_type, consumer_id, flag_id, score, rule_ids, evidence_json, \
              occurred_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        ))
        .bind(finding.source_outbox_id)
        .bind(finding.subject_type)
        .bind(consumer_id)
        .bind(flag.flag_id.as_uuid())
        .bind(finding.evaluation.score)
        .bind(&finding.evaluation.rule_ids)
        .bind(&finding.evaluation.evidence)
        .bind(finding.occurred_at)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    async fn announce_flag(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        event_type: EventType,
        flag: &RiskFlag,
        finding: &Finding<'_>,
        now: DateTime<Utc>,
    ) -> TxResult<()> {
        self.append_audit_event_in_tx(
            tx,
            None,
            EventSource::RiskEngine,
            event_type,
            None,
            json!({
                "flag_id": flag.flag_id,
                "subject_type": &flag.subject_type,
                "subject_id": &flag.subject_id,
                "involved_accounts": &flag.involved_accounts,
                "score": flag.score,
                "severity": flag.severity,
                "rule_ids": &flag.rule_ids,
                "action_taken": &flag.action_taken,
                "evidence_json": &flag.evidence_json,
                "event_count": flag.event_count,
                "source_outbox_id": finding.source_outbox_id,
            }),
            flag,
            now,
        )
        .await
    }

    /// Carries out the recommended action and reports what came of it.
    async fn apply_mitigation(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        finding: &Finding<'_>,
        flag_id: FlagId,
        now: DateTime<Utc>,
    ) -> TxResult<String> {
        let evaluation = &finding.evaluation;
        match evaluation.action {
            RiskAction::None | RiskAction::WebhookAlert => {
                return Ok(evaluation.action.as_str().to_string());
            }
            RiskAction::PayoutHold | RiskAction::AccountQuarantine => {}
        }
        let ctx = AdminContext::new(
            OperatorId::new("risk_engine")?,
            format!(
                "risk flag {flag_id} ({}, score {})",
                evaluation.rule_ids.join(", "),
                evaluation.score
            ),
        )?;
        let mut achieved: Vec<&str> = Vec::new();
        if evaluation.action == RiskAction::AccountQuarantine {
            // Before the listing, because erasing a player locks the identity first as well.
            // Sorted so that two workers never wait for each other's account.
            let subjects: BTreeSet<&str> = finding.accountable.iter().map(String::as_str).collect();
            for subject in subjects {
                let subject = Uuid::parse_str(subject).map_err(|_| EconomyError::Internal {
                    message: format!("subject id `{subject}` is not a UUID"),
                })?;
                let outcome = self
                    .economy
                    .quarantine_subject_in_tx(
                        tx,
                        &ctx,
                        finding.realm_id,
                        SubjectId::from_uuid(subject),
                        now,
                    )
                    .await?;
                let done = match outcome {
                    QuarantineOutcome::Quarantined => "account_quarantined",
                    QuarantineOutcome::AlreadyQuarantined => "account_already_quarantined",
                    QuarantineOutcome::ErasedAccount => "account_erased",
                    QuarantineOutcome::UnknownAccount => "account_unknown",
                };
                if !achieved.contains(&done) {
                    achieved.push(done);
                }
            }
        }
        if let Some(listing_id) = finding.listing_id {
            let hold_until = now + Duration::hours(self.config.delayed_payout_hold_hours);
            let outcome = self
                .economy
                .extend_payout_hold_in_tx(
                    tx,
                    &ctx,
                    finding.realm_id,
                    ListingId::from_uuid(listing_id),
                    hold_until,
                )
                .await?;
            let done = match outcome {
                PayoutHoldOutcome::Held => "payout_held",
                PayoutHoldOutcome::AlreadySettled => "payout_already_settled",
                PayoutHoldOutcome::NotFound => "sale_not_found",
            };
            achieved.insert(0, done);
        }
        if achieved.is_empty() {
            // Nobody involved can be held to account.
            achieved.push(RiskAction::WebhookAlert.as_str());
        }
        Ok(achieved.join(","))
    }

    /// Writes a flag's forensic timeline entry and the outbox event alerting systems consume.
    #[allow(clippy::too_many_arguments)]
    async fn append_audit_event_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        actor_ref: Option<&str>,
        source: EventSource,
        event_type: EventType,
        reason_code: Option<&str>,
        state_after: Value,
        flag: &RiskFlag,
        now: DateTime<Utc>,
    ) -> TxResult<()> {
        let accounts = flag
            .involved_accounts
            .iter()
            .filter(|a| !a.is_empty())
            .map(|a| EntityRef::new(EntityType::Account, a.clone()));
        let primary = match flag.subject_type.as_str() {
            "auction_sale" => EntityRef::new(EntityType::Listing, flag.subject_id.clone()),
            "p2p_trade" => EntityRef::new(EntityType::Trade, flag.subject_id.clone()),
            _ => accounts
                .clone()
                .next()
                .unwrap_or_else(|| EntityRef::new(EntityType::Account, flag.subject_id.clone())),
        };
        let refs: Vec<EntityRef> = std::iter::once(primary).chain(accounts).collect();
        self.economy
            .append_event_in_tx(
                tx,
                &flag.realm_id,
                TxId::new_v7(now),
                CorrelationId::new_v7(now),
                None,
                None,
                actor_ref,
                None,
                source,
                event_type,
                reason_code,
                None,
                Some(state_after),
                &refs,
                now,
            )
            .await?;
        Ok(())
    }

    /// Lists risk flags for a realm, optionally filtered by status.
    pub async fn list_flags(
        &self,
        realm_id: &RealmId,
        status: Option<RiskFlagStatus>,
        limit: i64,
    ) -> Result<Vec<RiskFlag>> {
        let cap = limit.clamp(1, 500);
        let (mut tx, _) = self.economy.begin_read_tx().await?;
        let rows = stmt::query(&self.sql(&format!(
            "SELECT {FLAG_COLUMNS} FROM {{{{S}}}}.risk_flags \
             WHERE realm_id = $1 AND ($2::TEXT IS NULL OR status = $2) \
             ORDER BY created_at DESC, flag_id DESC \
             LIMIT $3"
        )))
        .bind(realm_id.as_str())
        .bind(status.map(RiskFlagStatus::as_str))
        .bind(cap)
        .fetch_all(&mut *tx)
        .await
        .map_err(map_err)?;
        tx.commit().await.map_err(map_err)?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push(decode_risk_flag(&r)?);
        }
        Ok(out)
    }

    /// Resolves/triages a risk flag (`Investigating`, `Dismissed`, `Confirmed`) with GM attribution.
    pub async fn resolve_flag(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        flag_id: FlagId,
        new_status: RiskFlagStatus,
    ) -> Result<RiskFlag> {
        self.economy
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.economy.begin_tx().await?;
                let row = stmt::query(&self.sql(&format!(
                    "UPDATE {{{{S}}}}.risk_flags \
                     SET status = $3, resolved_at = $4, resolved_by = $5 \
                     WHERE realm_id = $1 AND flag_id = $2 \
                     RETURNING {FLAG_COLUMNS}"
                )))
                .bind(realm_id.as_str())
                .bind(flag_id.as_uuid())
                .bind(new_status.as_str())
                .bind(now)
                .bind(ctx.operator_id.as_str())
                .fetch_optional(&mut *tx)
                .await?
                .ok_or_else(|| EconomyError::NotFound {
                    entity_type: "risk_flag".to_string(),
                    entity_id: flag_id.to_string(),
                })?;
                let flag = decode_risk_flag(&row)?;
                self.append_audit_event_in_tx(
                    &mut tx,
                    Some(ctx.operator_id.as_str()),
                    EventSource::GmCli,
                    EventType::RiskFlagResolved,
                    Some(&ctx.reason),
                    json!({
                        "flag_id": flag_id,
                        "status": new_status,
                        "resolved_by": ctx.operator_id.as_str(),
                        "subject_type": &flag.subject_type,
                        "subject_id": &flag.subject_id,
                        "involved_accounts": &flag.involved_accounts,
                    }),
                    &flag,
                    now,
                )
                .await?;
                tx.commit().await?;
                Ok(flag)
            })
            .await
    }
}

fn decode_risk_flag(r: &PgRow) -> Result<RiskFlag> {
    Ok(RiskFlag {
        flag_id: FlagId::from_uuid(r.try_get("flag_id").map_err(map_err)?),
        realm_id: RealmId::from_stored(r.try_get::<String, _>("realm_id").map_err(map_err)?)?,
        subject_type: r.try_get("subject_type").map_err(map_err)?,
        subject_id: r.try_get("subject_id").map_err(map_err)?,
        involved_accounts: r.try_get("involved_accounts").map_err(map_err)?,
        score: r.try_get("score").map_err(map_err)?,
        severity: RiskSeverity::from_str(&r.try_get::<String, _>("severity").map_err(map_err)?)?,
        rule_ids: r.try_get("rule_ids").map_err(map_err)?,
        evidence_json: r.try_get("evidence_json").map_err(map_err)?,
        status: RiskFlagStatus::from_str(&r.try_get::<String, _>("status").map_err(map_err)?)?,
        action_taken: r.try_get("action_taken").map_err(map_err)?,
        created_at: r.try_get("created_at").map_err(map_err)?,
        event_count: r.try_get("event_count").map_err(map_err)?,
        last_event_at: r.try_get("last_event_at").map_err(map_err)?,
        resolved_at: r.try_get("resolved_at").map_err(map_err)?,
        resolved_by: r.try_get("resolved_by").map_err(map_err)?,
    })
}
