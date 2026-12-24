//! PostgreSQL outbox consumer applying the anti-RMT rules, automated mitigation (delayed
//! payout holds and optional quarantine), and GM risk flag triage APIs.

use crate::baselines;
use crate::edges::{self, EdgeSource, NewEdge};
use crate::events::{RiskEvent, Sale, Trade, Transfer};
use crate::flags::Finding;
use crate::graph::{GraphSignals, evaluate_graph_signals};
use crate::rules::{
    AuctionSaleSignal, ConfidenceLevel, ContextTags, Giver, ItemValuation, MarketPriceBaseline,
    P2pSide, RiskConfig, RiskEvaluation, RiskFlag, evaluate_auction_sale, evaluate_p2p_trade,
    one_sided_giver,
};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{Postgres, Transaction};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;
use trademaster_domain::events::OutboxEvent;
use trademaster_domain::{CurrencyId, EconomyError, RealmId, Result, TemplateId};
use trademaster_pg::error::map_sqlx_error;
use trademaster_pg::outbox::MAX_CONSUMER_ID_LEN;
use trademaster_pg::stmt::{self, SqlText};
use trademaster_pg::{OutboxCursor, PgEconomy, TxFailure, TxResult};
use uuid::Uuid;

const MAX_BATCH: i64 = 500;
/// Statement timeouts after which an event is evaluated without the transfer rules.
const MAX_TIMEOUTS: i32 = 3;
const HOUSEKEEPING_INTERVAL: std::time::Duration = std::time::Duration::from_secs(300);
/// Failures on a working database after which an event is given up on.
const MAX_ATTEMPTS: u32 = 3;

pub(crate) fn map_err(e: sqlx::Error) -> EconomyError {
    match map_sqlx_error(e) {
        EconomyError::Internal { message } => EconomyError::Internal {
            message: format!("risk storage error: {message}"),
        },
        other => other,
    }
}

/// Asynchronous anti-RMT & anomaly flagging engine consuming Trademaster's transactional outbox.
#[derive(Clone)]
pub struct RiskEngine {
    pub(crate) economy: PgEconomy,
    pub(crate) config: RiskConfig,
    last_housekeeping: Arc<Mutex<Option<Instant>>>,
}

/// Outcome of [`RiskEngine::poll_outbox_fallible`].
#[derive(Debug)]
pub struct RiskPoll<E> {
    /// Flags raised or escalated.
    pub flags: Vec<RiskFlag>,
    /// Events evaluated and acknowledged, whether they raised a flag or not.
    pub evaluated: usize,
    /// Events read from the outbox, including those no rule looks at. When it reaches the
    /// batch size, more are probably waiting.
    pub read: usize,
    /// The resolver's error that ended the batch early. Its event and those after it were not
    /// touched and are read again by the next poll.
    pub stopped_by: Option<E>,
    /// Why the database could not finish the batch, usually that it was busy. The remaining
    /// events are not lost: the next poll reads them again.
    pub interrupted_by: Option<EconomyError>,
}

/// An event some rule looks at.
pub(crate) struct Relevant {
    pub event: OutboxEvent,
    pub parsed: RiskEvent,
}

/// What reading an event gave: something to evaluate, `None` when no rule looks at it, or why
/// it cannot be read.
type Reading = std::result::Result<Option<Box<Relevant>>, String>;

enum Work {
    Evaluate(Box<Relevant>, ContextTags),
    SetAside(String),
}

/// Whether an event is related to other transfers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TransferRules {
    Apply,
    /// Used when relating it takes longer than the database allows.
    Skip,
}

/// How much of an event to attempt.
enum Attempt<'a> {
    Full,
    /// Everything but the transfer rules, noting why in a dead letter.
    WithoutTransferRules(&'a str),
    /// Nothing but the dead letter.
    GiveUp(&'a str),
}

/// Events read for a batch, with how often each hit the statement timeout before.
type Batch = Vec<(OutboxCursor, Reading, i32)>;

/// What became of one event.
enum Step {
    Done(Vec<RiskFlag>),
    /// Another worker of the same consumer is already past it; this event comes next.
    Overtaken(Option<OutboxCursor>),
    /// Another worker of the same consumer is evaluating right now.
    Elsewhere,
}

impl RiskEngine {
    /// Creates a new [`RiskEngine`] backed by `economy` and `config`.
    ///
    /// An unusable `config` is reported by the first poll; see [`RiskConfig::validate`].
    pub fn new(economy: PgEconomy, config: RiskConfig) -> Self {
        Self {
            economy,
            config,
            last_housekeeping: Arc::default(),
        }
    }

    pub(crate) fn sql(&self, template: &str) -> SqlText {
        self.economy.sql(template)
    }

    /// Recomputes 10% trimmed-median rolling baselines (`short`: 24h, `med`: 7d) from auction
    /// sales, and marks items without sales in the last 7 days as unpriced. Returns the number
    /// of baselines computed, or 0 when another process is refreshing them right now.
    ///
    /// Sales from before a template's last market reset and sales that were rolled back do not
    /// count. During a discovery window the template stays `'unpriced'`.
    pub async fn refresh_baselines(&self) -> Result<usize> {
        baselines::refresh(&self.economy).await
    }

    /// Reads a stored [`MarketPriceBaseline`] for `(realm, template, bucket, currency)`.
    ///
    /// While a template is in its discovery window, buckets and currencies without a stored
    /// baseline are reported as unpriced rather than missing.
    pub async fn get_baseline(
        &self,
        realm_id: &RealmId,
        template_id: &TemplateId,
        valuation_bucket: &str,
        currency_id: &CurrencyId,
    ) -> Result<Option<MarketPriceBaseline>> {
        let (mut tx, now) = self.economy.begin_read_tx().await?;
        let found = baselines::load_in_tx(
            &self.economy,
            &mut tx,
            realm_id,
            &[(template_id, valuation_bucket)],
            Some(currency_id),
            now,
        )
        .await?;
        tx.commit().await.map_err(map_err)?;
        Ok(found.into_iter().next())
    }

    /// Consumes up to `batch_size` (at most 500) new events for `consumer_id`, evaluates all 7
    /// anti-RMT rules across auction sales, direct currency transfers, and P2P trades, persists
    /// any triggered [`RiskFlag`]s (alongside forensic timeline & webhook outbox events), and
    /// applies configured mitigations (Delayed Payout Holds and optional Critical quarantine).
    ///
    /// Each event is evaluated in a transaction of its own that also contains its flags, their
    /// mitigation, and the consumer's position, so it takes effect exactly once however many
    /// workers share a `consumer_id` and wherever they are interrupted. A worker that finds
    /// another one at work returns early instead of waiting for it. Different consumer ids
    /// evaluate the same events independently. An event that cannot be processed is recorded
    /// (see [`Self::list_dead_letters`]) and skipped.
    ///
    /// The position is kept in the outbox under `risk:<consumer_id>`. A consumer that is not
    /// used any more holds back pruning until `economy.outbox().unregister(..)` removes it.
    ///
    /// # Errors
    /// Fails without losing events when the database is busy or unavailable. When that
    /// happens after some events were completed, their flags are returned and the rest of the
    /// batch is left for the next call. A short or empty result therefore does not prove that
    /// nothing is waiting; [`Self::poll_outbox_fallible`] tells the difference.
    pub async fn poll_outbox(&self, consumer_id: &str, batch_size: i64) -> Result<Vec<RiskFlag>> {
        self.poll_outbox_with_context(consumer_id, batch_size, |_, _| ContextTags::default())
            .await
    }

    /// Like [`Self::poll_outbox`], allowing the host game to attach optional contextual
    /// [`ContextTags`] (`same_guild`, `friend_days`, `min_account_age_days`) per
    /// `(realm_id, involved_subjects)` as score dampeners or new-account risk multipliers.
    ///
    /// The resolver is called once per evaluated event, before its transaction begins. When it
    /// can fail, use [`Self::poll_outbox_fallible`].
    pub async fn poll_outbox_with_context<F>(
        &self,
        consumer_id: &str,
        batch_size: i64,
        mut context_resolver: F,
    ) -> Result<Vec<RiskFlag>>
    where
        F: FnMut(&RealmId, &[String]) -> ContextTags,
    {
        let poll = self
            .poll_outbox_fallible(consumer_id, batch_size, |realm, involved| {
                Ok::<_, std::convert::Infallible>(context_resolver(realm, involved))
            })
            .await?;
        Ok(poll.flags)
    }

    /// Like [`Self::poll_outbox_with_context`] for a resolver that can fail.
    ///
    /// An event is never judged without its tags, which could hold a payout or freeze a player
    /// wrongly. The batch ends at the first failure, and everything done before it is returned
    /// along with the error.
    pub async fn poll_outbox_fallible<F, E>(
        &self,
        consumer_id: &str,
        batch_size: i64,
        mut context_resolver: F,
    ) -> Result<RiskPoll<E>>
    where
        F: FnMut(&RealmId, &[String]) -> std::result::Result<ContextTags, E>,
    {
        self.config.validate()?;
        let outbox_consumer = outbox_consumer_id(consumer_id)?;
        self.economy.adopt_foreign_outbox_rows().await?;
        let fetched = self
            .fetch(&outbox_consumer, batch_size.clamp(1, MAX_BATCH))
            .await?;

        let mut poll = RiskPoll {
            flags: Vec::new(),
            evaluated: 0,
            read: fetched.len(),
            stopped_by: None,
            interrupted_by: None,
        };
        let mut skipped: Option<OutboxCursor> = None;
        let mut next: Option<OutboxCursor> = None;
        for (cursor, reading, timeouts) in fetched {
            // Another worker got ahead: go on where the consumer is now.
            if next.is_some_and(|n| cursor < n) {
                continue;
            }
            next = None;
            let work = match reading {
                Err(reason) => Work::SetAside(reason),
                Ok(None) => {
                    skipped = Some(cursor);
                    continue;
                }
                Ok(Some(relevant)) => {
                    let tags = match &relevant.parsed {
                        RiskEvent::Rollback { .. } => Ok(ContextTags::default()),
                        parsed => context_resolver(&relevant.event.realm_id, &parsed.involved()),
                    };
                    match tags {
                        Ok(tags) => Work::Evaluate(relevant, tags),
                        Err(err) => {
                            poll.stopped_by = Some(err);
                            break;
                        }
                    }
                }
            };
            match self
                .process(&outbox_consumer, consumer_id, cursor, &work, timeouts)
                .await
            {
                Ok(Step::Done(raised)) => {
                    skipped = None;
                    poll.evaluated += 1;
                    poll.flags.extend(raised);
                }
                Ok(Step::Overtaken(Some(position))) if position > cursor => {
                    skipped = None;
                    next = Some(position);
                }
                // Nothing left, or the consumer was set back: what was read is out of date.
                Ok(Step::Overtaken(_)) => return Ok(poll),
                // Events are evaluated one after the other, so a second worker could only wait.
                // More of them would make each other slower and occupy a connection each.
                Ok(Step::Elsewhere) => return Ok(poll),
                Err(err) if poll.evaluated > 0 => {
                    tracing::warn!(
                        consumer = consumer_id, error = %err,
                        "risk poll stopped early; the remaining events are read again"
                    );
                    poll.interrupted_by = Some(err);
                    return Ok(poll);
                }
                Err(err) => return Err(err),
            }
        }
        let finished = self
            .finish_batch(&outbox_consumer, skipped, poll.evaluated > 0)
            .await;
        match finished {
            Err(err) if poll.evaluated > 0 || poll.stopped_by.is_some() => {
                tracing::warn!(
                    consumer = consumer_id, error = %err,
                    "could not move past irrelevant events; they are read again"
                );
                poll.interrupted_by = Some(err);
                Ok(poll)
            }
            Err(err) => Err(err),
            Ok(()) => Ok(poll),
        }
    }

    /// Reads the next events after the consumer's position.
    async fn fetch(&self, outbox_consumer: &str, mut limit: i64) -> Result<Batch> {
        loop {
            let read = self
                .economy
                .execute_in_background(|_| async move {
                    separate_timeout(self.fetch_once(outbox_consumer, limit).await)
                })
                .await?;
            match read {
                Ok(batch) => return Ok(batch),
                Err(message) if limit == 1 => return Err(EconomyError::Busy { message }),
                // Large payloads: read fewer at once.
                Err(_) => limit = (limit / 8).max(1),
            }
        }
    }

    async fn fetch_once(&self, outbox_consumer: &str, limit: i64) -> TxResult<Batch> {
        let (mut tx, _) = self.economy.begin_tx().await?;
        let events = self
            .economy
            .outbox()
            .try_poll_undecoded_in_tx(&mut tx, outbox_consumer, limit)
            .await?;
        // Another worker is at work, and reading its events would only hold it up.
        let Some(events) = events else {
            tx.commit().await?;
            return Ok(Batch::new());
        };
        let ids: Vec<Uuid> = events.iter().map(|(c, _)| c.outbox_id).collect();
        // Events seen before the consumer was migrated come with a count of -1. The watermark
        // takes over from the skips once another server has adopted the outbox.
        let notes: BTreeMap<Uuid, i32> = stmt::query_as(&self.sql(
            "SELECT outbox_id, -1 FROM {{S}}.risk_consumer_skips \
             WHERE consumer_id = $1 AND outbox_id = ANY($2) \
             UNION ALL \
             SELECT outbox_id, timeouts FROM {{S}}.risk_event_timeouts \
             WHERE consumer_id = $1 AND outbox_id = ANY($2) \
             UNION ALL \
             SELECT e.outbox_id, -1 FROM {{S}}.risk_consumer_watermarks w \
             JOIN {{S}}.outbox_origin o ON o.recorded_at <> w.origin_recorded_at \
             JOIN {{S}}.outbox_events e \
               ON (e.occurred_at, e.outbox_id) <= (w.judged_until, w.judged_until_id) \
             WHERE w.consumer_id = $1 AND e.outbox_id = ANY($2)",
        ))
        .bind(outbox_consumer)
        .bind(ids)
        .fetch_all(&mut *tx)
        .await?
        .into_iter()
        .collect();
        tx.commit().await?;
        Ok(events
            .into_iter()
            .map(|(cursor, event)| {
                let timeouts = notes.get(&cursor.outbox_id).copied().unwrap_or(0);
                if timeouts < 0 {
                    return (cursor, Ok(None), 0);
                }
                let reading = event.and_then(|event| {
                    let parsed = RiskEvent::parse(&event)?;
                    Ok(parsed.map(|parsed| Box::new(Relevant { event, parsed })))
                });
                (cursor, reading.map_err(|err| err.to_string()), timeouts)
            })
            .collect())
    }

    /// Acknowledges trailing irrelevant events and forgets data no consumer needs.
    async fn finish_batch(
        &self,
        outbox_consumer: &str,
        skipped: Option<OutboxCursor>,
        prune: bool,
    ) -> Result<()> {
        if skipped.is_none() && !prune {
            return Ok(());
        }
        let skipped = skipped.as_ref();
        let clean_up = prune && self.housekeeping_is_due();
        self.economy
            .execute_in_background(|_| async move {
                let (mut tx, now) = self.economy.begin_tx().await?;
                if let Some(cursor) = skipped {
                    self.ack(&mut tx, outbox_consumer, cursor, now).await?;
                }
                if prune {
                    edges::prune_in_tx(&self.economy, &mut tx, now).await?;
                }
                if clean_up {
                    self.housekeeping_in_tx(&mut tx, now).await?;
                }
                tx.commit().await?;
                Ok(())
            })
            .await
    }

    fn housekeeping_is_due(&self) -> bool {
        let mut last = self
            .last_housekeeping
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let due = last.is_none_or(|at| at.elapsed() >= HOUSEKEEPING_INTERVAL);
        if due {
            *last = Some(Instant::now());
        }
        due
    }

    async fn ack(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        outbox_consumer: &str,
        cursor: &OutboxCursor,
        now: DateTime<Utc>,
    ) -> TxResult<bool> {
        self.economy
            .outbox()
            .ack_in_tx(tx, outbox_consumer, cursor, now)
            .await
    }

    /// Evaluates one event, giving up on it only when the database works and it still fails.
    ///
    /// Waiting for a lock or a connection says nothing about the event, so it is tried again
    /// without end. A statement timeout may come from the event itself: after
    /// `MAX_TIMEOUTS` of them, counted in the database across workers and restarts, the
    /// event is evaluated without the transfer rules, and if that is too slow too it is set
    /// aside altogether.
    async fn process(
        &self,
        outbox_consumer: &str,
        consumer_id: &str,
        cursor: OutboxCursor,
        work: &Work,
        timeouts: i32,
    ) -> Result<Step> {
        let try_once = async |attempt: &Attempt<'_>, timed_out: bool| {
            self.economy
                .execute_in_background(|_| async move {
                    separate_timeout(
                        self.process_once(
                            outbox_consumer,
                            consumer_id,
                            &cursor,
                            work,
                            attempt,
                            timed_out,
                        )
                        .await,
                    )
                })
                .await
        };
        let mut reason = (timeouts >= MAX_TIMEOUTS)
            .then(|| format!("{timeouts} attempts hit the statement timeout"));
        let mut failures = 0;
        loop {
            let attempt = match &reason {
                None => Attempt::Full,
                Some(reason) => Attempt::WithoutTransferRules(reason),
            };
            let err = match try_once(&attempt, timeouts > 0 || reason.is_some()).await {
                Ok(Ok(step)) => return Ok(step),
                Ok(Err(message)) if reason.is_none() => {
                    let count = self.record_timeout(outbox_consumer, &cursor).await?;
                    if count < MAX_TIMEOUTS {
                        return Err(EconomyError::Busy { message });
                    }
                    reason = Some(message);
                    continue;
                }
                Ok(Err(message)) => EconomyError::Busy { message },
                Err(err) if err.is_retryable() => return Err(err),
                Err(err) => err,
            };
            // Tells a failing event from a failing database.
            let (tx, _) = self.economy.begin_read_tx().await?;
            tx.commit().await.map_err(map_err)?;
            failures += 1;
            if failures >= MAX_ATTEMPTS || err.is_retryable() {
                return try_once(&Attempt::GiveUp(&err.to_string()), true)
                    .await?
                    .map_err(|message| EconomyError::Busy { message });
            }
        }
    }

    /// Makes waiting for a lock end before the statement timeout, whatever is configured, so it
    /// is never taken for an event that is too slow to evaluate.
    async fn report_locks_as_such(&self, tx: &mut Transaction<'_, Postgres>) -> TxResult<()> {
        let config = self.economy.config();
        let (lock, statement) = (config.lock_timeout_ms, config.statement_timeout_ms);
        if statement == 0 || (lock > 0 && lock < statement) {
            return Ok(());
        }
        stmt::query("SELECT set_config('lock_timeout', $1, true)")
            .bind(format!("{}ms", (statement / 2).max(1)))
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    async fn record_timeout(&self, outbox_consumer: &str, cursor: &OutboxCursor) -> Result<i32> {
        self.economy
            .execute_in_background(|_| async move {
                let (mut tx, now) = self.economy.begin_tx().await?;
                let count = stmt::query_scalar(&self.sql(
                    "INSERT INTO {{S}}.risk_event_timeouts AS t (consumer_id, outbox_id, timeouts, last_at) \
                     VALUES ($1, $2, 1, $3) \
                     ON CONFLICT (consumer_id, outbox_id) DO UPDATE \
                     SET timeouts = t.timeouts + 1, last_at = EXCLUDED.last_at \
                     RETURNING timeouts",
                ))
                .bind(outbox_consumer)
                .bind(cursor.outbox_id)
                .bind(now)
                .fetch_one(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(count)
            })
            .await
    }

    /// One transaction: acknowledgement, evaluation, flags, and mitigation, or as much of it
    /// as `attempt` asks for.
    ///
    /// Most events raise nothing. Those are not worth waiting for the disk: a crash that undoes
    /// the evaluation undoes the acknowledgement with it, and the event is read again.
    async fn process_once(
        &self,
        outbox_consumer: &str,
        consumer_id: &str,
        cursor: &OutboxCursor,
        work: &Work,
        attempt: &Attempt<'_>,
        timed_out: bool,
    ) -> TxResult<Step> {
        let (mut tx, now) = self.economy.begin_forgettable_tx().await?;
        self.report_locks_as_such(&mut tx).await?;
        // The batch was read without gaps and in order, and a consumer never moves back, so if
        // it is not past this event yet then everything before it has been dealt with, here or
        // by another worker.
        let acknowledged = self
            .economy
            .outbox()
            .try_ack_in_tx(&mut tx, outbox_consumer, cursor, now)
            .await?;
        let Some(acknowledged) = acknowledged else {
            tx.commit().await?;
            return Ok(Step::Elsewhere);
        };
        if !acknowledged {
            let position = self
                .economy
                .outbox()
                .poll_undecoded_in_tx(&mut tx, outbox_consumer, 1)
                .await?
                .first()
                .map(|(next, _)| *next);
            tx.commit().await?;
            return Ok(Step::Overtaken(position));
        }
        if timed_out {
            stmt::query(&self.sql(
                "DELETE FROM {{S}}.risk_event_timeouts WHERE consumer_id = $1 AND outbox_id = $2",
            ))
            .bind(outbox_consumer)
            .bind(cursor.outbox_id)
            .execute(&mut *tx)
            .await?;
        }
        let (rules, note) = match (work, attempt) {
            (Work::SetAside(reason), _) => (None, Some(reason.clone())),
            (_, Attempt::GiveUp(reason)) => (None, Some((*reason).to_string())),
            (_, Attempt::Full) => (Some(TransferRules::Apply), None),
            (_, Attempt::WithoutTransferRules(reason)) => (
                Some(TransferRules::Skip),
                Some(format!("evaluated without the transfer rules: {reason}")),
            ),
        };
        let flags = match (work, rules) {
            (Work::Evaluate(relevant, tags), Some(rules)) => {
                self.evaluate(&mut tx, consumer_id, relevant, tags, rules)
                    .await?
            }
            _ => Vec::new(),
        };
        if let Some(note) = note {
            self.record_dead_letter(&mut tx, consumer_id, cursor, &note, now)
                .await?;
            self.economy.make_durable(&mut tx).await?;
        } else if !flags.is_empty() {
            self.economy.make_durable(&mut tx).await?;
        }
        tx.commit().await?;
        Ok(Step::Done(flags))
    }

    pub(crate) async fn evaluate(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        consumer_id: &str,
        relevant: &Relevant,
        tags: &ContextTags,
        rules: TransferRules,
    ) -> TxResult<Vec<RiskFlag>> {
        let Relevant { event, parsed } = relevant;
        let valuations = match parsed {
            RiskEvent::Trade(trade) => self.value_items(tx, event, trade).await?,
            _ => Vec::new(),
        };
        let (tx_id, moved) = match parsed {
            RiskEvent::Rollback { target_tx_id } => {
                edges::forget_in_tx(&self.economy, tx, &event.realm_id, *target_tx_id).await?;
                return Ok(Vec::new());
            }
            RiskEvent::Sale(sale) => (
                sale.tx_id,
                vec![NewEdge {
                    currency_id: sale.currency_id.clone(),
                    from: sale.buyer,
                    to: sale.seller,
                    amount: sale.total_price,
                    one_sided: false,
                    auction: true,
                }],
            ),
            RiskEvent::Trade(trade) => (trade.tx_id, self.net_movements(trade, &valuations)),
            RiskEvent::Transfer(transfer) => (
                transfer.tx_id,
                vec![NewEdge {
                    currency_id: transfer.currency_id.clone(),
                    from: transfer.sender,
                    to: transfer.receiver,
                    amount: transfer.amount,
                    one_sided: true,
                    auction: false,
                }],
            ),
        };
        let involved = parsed.involved();
        let outbox_id = event.outbox_id.as_uuid();
        let edge_seq = if moved.is_empty() || rules == TransferRules::Skip {
            let reversed =
                edges::was_rolled_back_in_tx(&self.economy, tx, &event.realm_id, tx_id).await?;
            (!reversed).then_some(0)
        } else {
            let source = EdgeSource {
                outbox_id,
                tx_id,
                occurred_at: event.occurred_at,
            };
            edges::record_in_tx(&self.economy, tx, &event.realm_id, &source, &moved).await?
        };
        // An operator has dealt with this event by taking it back.
        let Some(edge_seq) = edge_seq else {
            return Ok(Vec::new());
        };

        let finding = |subject_type, subject_id: String, evaluation| Finding {
            realm_id: &event.realm_id,
            source_outbox_id: outbox_id,
            occurred_at: event.occurred_at,
            merge_key: None,
            subject_type,
            subject_id,
            involved: involved.clone(),
            accountable: involved.clone(),
            amount: 0,
            total: 0,
            evaluation,
            listing_id: None,
        };
        let gift = |evaluation: RiskEvaluation| {
            let giver = match evaluation
                .evidence
                .get("giving_side")
                .and_then(Value::as_str)
            {
                Some("b") => 1,
                _ => 0,
            };
            let (giver, receiver) = (involved[giver].clone(), &involved[1 - giver]);
            let mut finding = finding("p2p_trade", event.aggregate_id.clone(), evaluation);
            let currency = finding.evaluation.evidence.get("currency_id");
            finding.merge_key = Some(json!(["gift", currency, giver, receiver]).to_string());
            finding.accountable = vec![giver];
            let evidence = &finding.evaluation.evidence;
            let amount = |field: &str| match evidence.get(field) {
                Some(Value::String(text)) => text.parse().ok(),
                Some(value) => value.as_i64(),
                None => None,
            };
            finding.amount = amount("pure_currency_amount")
                .max(amount("net_fmv_delta"))
                .unwrap_or(0);
            finding.total = finding.amount.into();
            finding
        };
        let mut findings = vec![match parsed {
            RiskEvent::Sale(sale) => Finding {
                listing_id: Some(sale.listing_id),
                // Sellers do not choose who overpays them; the payout hold is for them.
                accountable: vec![sale.buyer.to_string()],
                ..finding(
                    "auction_sale",
                    event.aggregate_id.clone(),
                    self.evaluate_sale(tx, event, sale, tags).await?,
                )
            },
            RiskEvent::Trade(trade) => gift(evaluate_p2p_trade(
                &self.config,
                &trade.initiator_gives,
                &trade.counterparty_gives,
                &valuations,
                tags,
            )),
            RiskEvent::Transfer(transfer) => gift(self.evaluate_transfer(transfer, tags)),
            RiskEvent::Rollback { .. } => return Ok(Vec::new()),
        }];
        let chain = match rules {
            TransferRules::Apply => {
                self.evaluate_graph(tx, event, &moved, edge_seq, tags)
                    .await?
            }
            TransferRules::Skip => None,
        };
        if let Some(chain) = chain {
            let mut finding = finding("transfer_chain", chain.sender.clone(), chain.evaluation);
            for account in &chain.members {
                if !finding.involved.contains(account) {
                    finding.involved.push(account.clone());
                }
            }
            finding.accountable = chain.accountable;
            finding.amount = chain.amount;
            finding.total = chain.total;
            finding.merge_key = Some(chain.merge_key);
            findings.push(finding);
        }

        let mut flags = Vec::new();
        for finding in findings {
            if let Some(severity) = finding.evaluation.severity {
                flags.extend(self.raise_flag(tx, consumer_id, finding, severity).await?);
            }
        }
        Ok(flags)
    }

    async fn evaluate_sale(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        event: &OutboxEvent,
        sale: &Sale,
        tags: &ContextTags,
    ) -> TxResult<RiskEvaluation> {
        let baseline = baselines::load_in_tx(
            &self.economy,
            tx,
            &event.realm_id,
            &[(&sale.template_id, sale.valuation_bucket.as_str())],
            Some(&sale.currency_id),
            event.occurred_at,
        )
        .await?;
        Ok(evaluate_auction_sale(
            &self.config,
            &AuctionSaleSignal {
                unit_price: sale.unit_price,
                min_active_market_price: sale.min_active_market_price,
                cheaper_active_count: sale.cheaper_active_count,
                sale_age_secs: sale.age_secs,
                baseline: baseline.first(),
                appraised_value: sale.appraised_value,
                now: event.occurred_at,
                context: tags,
            },
        ))
    }

    fn evaluate_transfer(&self, transfer: &Transfer, tags: &ContextTags) -> RiskEvaluation {
        let given = P2pSide {
            currency: BTreeMap::from([(transfer.currency_id.clone(), transfer.amount)]),
            item_count: 0,
        };
        evaluate_p2p_trade(&self.config, &given, &P2pSide::default(), &[], tags)
    }

    /// Values a trade's items in every currency in which all of them have a reliable price.
    async fn value_items(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        event: &OutboxEvent,
        trade: &Trade,
    ) -> TxResult<Vec<ItemValuation>> {
        let Some(items) = trade.items.as_ref().filter(|items| !items.is_empty()) else {
            return Ok(Vec::new());
        };
        let unappraised: Vec<(&TemplateId, &str)> = items
            .iter()
            .filter(|i| i.appraised_value.is_none())
            .map(|i| (&i.template_id, i.valuation_bucket.as_str()))
            .collect();
        let mut prices: BTreeMap<CurrencyId, BTreeMap<(TemplateId, String), i64>> = BTreeMap::new();
        if !unappraised.is_empty() {
            let known = baselines::load_in_tx(
                &self.economy,
                tx,
                &event.realm_id,
                &unappraised,
                None,
                event.occurred_at,
            )
            .await?;
            for baseline in known {
                if let (Some(price), ConfidenceLevel::High) = baseline.active_fmv(event.occurred_at)
                {
                    prices
                        .entry(baseline.currency_id)
                        .or_default()
                        .insert((baseline.template_id, baseline.valuation_bucket), price);
                }
            }
        }
        // Appraisals carry no currency. They are taken to be in the one the prices of other
        // items suggest, or else in the one that carries most of the trade: any other could be
        // a token added to change how the items are read.
        let mut currencies: BTreeSet<Option<CurrencyId>> =
            prices.keys().cloned().map(Some).collect();
        if unappraised.is_empty() {
            let weight = |(c, amount): &(&CurrencyId, &i64)| {
                **amount as f64 / self.config.thresholds(Some(c)).value_asymmetry as f64
            };
            let main = trade
                .initiator_gives
                .currency
                .iter()
                .chain(&trade.counterparty_gives.currency)
                .filter(|(_, amount)| **amount > 0)
                .max_by(|x, y| weight(x).total_cmp(&weight(y)));
            currencies.insert(main.map(|(c, _)| c.clone()));
        }
        Ok(currencies
            .into_iter()
            .filter_map(|currency_id| {
                let prices = currency_id.as_ref().and_then(|c| prices.get(c));
                let (mut side_a, mut side_b) = (0i64, 0i64);
                for item in items {
                    let unit = item.appraised_value.or_else(|| {
                        let key = (item.template_id.clone(), item.valuation_bucket.clone());
                        prices.and_then(|p| p.get(&key)).copied()
                    })?;
                    let side = if item.from_initiator {
                        &mut side_a
                    } else {
                        &mut side_b
                    };
                    *side = side.saturating_add(unit.saturating_mul(item.quantity));
                }
                Some(ItemValuation {
                    currency_id,
                    side_a,
                    side_b,
                })
            })
            .collect())
    }

    /// Money each side ends up having given, per currency.
    fn net_movements(&self, trade: &Trade, valuations: &[ItemValuation]) -> Vec<NewEdge> {
        let (a, b) = (&trade.initiator_gives, &trade.counterparty_gives);
        if trade.initiator == trade.counterparty {
            return Vec::new();
        }
        let giver = one_sided_giver(&self.config, a, b, valuations);
        let edges = |side: &P2pSide, other: &P2pSide, from, to, who| -> Vec<NewEdge> {
            side.net_of(other)
                .map(|(currency, amount)| NewEdge {
                    currency_id: currency.clone(),
                    from,
                    to,
                    amount,
                    one_sided: giver == Some(who),
                    auction: false,
                })
                .collect()
        };
        let mut moved = edges(a, b, trade.initiator, trade.counterparty, Giver::SideA);
        moved.extend(edges(
            b,
            a,
            trade.counterparty,
            trade.initiator,
            Giver::SideB,
        ));
        moved
    }

    /// Evaluates the event's recorded movements one currency at a time. Returns the
    /// most suspicious result with its sender; the others are kept as evidence.
    async fn evaluate_graph(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        event: &OutboxEvent,
        moved: &[NewEdge],
        edge_seq: i64,
        tags: &ContextTags,
    ) -> TxResult<Option<Chain>> {
        let mut suspicious = Vec::new();
        for edge in moved {
            let signals = edges::signals_in_tx(
                &self.economy,
                tx,
                &self.config,
                &event.realm_id,
                edge,
                event.occurred_at,
                edge_seq,
            )
            .await?;
            let evaluation =
                evaluate_graph_signals(&self.config, &edge.currency_id, &signals, tags);
            if evaluation.severity.is_some() {
                suspicious.push(Chain::new(edge, &signals, evaluation));
            }
        }
        suspicious.sort_by_key(|c| std::cmp::Reverse(c.evaluation.score));
        let mut suspicious = suspicious.into_iter();
        let Some(mut worst) = suspicious.next() else {
            return Ok(None);
        };
        let others: Vec<Value> = suspicious
            .map(|c| {
                json!({
                    "sender": c.sender,
                    "score": c.evaluation.score,
                    "rule_ids": c.evaluation.rule_ids,
                    "evidence": c.evaluation.evidence,
                })
            })
            .collect();
        if let (false, Some(evidence)) =
            (others.is_empty(), worst.evaluation.evidence.as_object_mut())
        {
            evidence.insert("other_currencies".to_string(), Value::Array(others));
        }
        Ok(Some(worst))
    }
}

/// A suspicious result of the transfer rules.
struct Chain {
    sender: String,
    /// Everyone in a loop.
    members: Vec<String>,
    /// Who gave money away. Receiving it cannot be helped, and buying with it is no offence.
    accountable: Vec<String>,
    amount: i64,
    /// What the rule added up.
    total: i128,
    /// A loop is the same matter whichever of its members pays, a fan-out whoever is paid.
    merge_key: String,
    evaluation: RiskEvaluation,
}

impl Chain {
    fn new(edge: &NewEdge, signals: &GraphSignals, evaluation: RiskEvaluation) -> Self {
        let (sender, currency) = (edge.from.to_string(), &edge.currency_id);
        let only_fan_out = evaluation.rule_ids.iter().all(|r| r == "MULE_FAN_OUT");
        let mut members = Vec::new();
        let (key, accountable, total) = if let Some(cycle) = &signals.wash_cycle {
            members.extend(cycle.path.iter().skip(1).cloned());
            members.sort_unstable();
            let accountable = cycle.accountable().into_iter().map(String::from).collect();
            let key = json!(["loop", currency, &members]);
            (key, accountable, edge.amount.into())
        } else if only_fan_out {
            let key = json!(["fan_out", currency, &sender]);
            (key, vec![sender.clone()], signals.given_total)
        } else {
            (
                json!(["pair", currency, &sender, edge.to]),
                vec![sender.clone()],
                signals.pair_sent - signals.pair_returned,
            )
        };
        Self {
            sender,
            members,
            accountable,
            amount: edge.amount,
            total,
            merge_key: key.to_string(),
            evaluation,
        }
    }
}

/// Name under which a risk consumer keeps its position in the outbox.
fn outbox_consumer_id(consumer_id: &str) -> Result<String> {
    const PREFIX: &str = "risk:";
    let longest = MAX_CONSUMER_ID_LEN - PREFIX.len();
    if consumer_id.trim().is_empty() || consumer_id.len() > longest || consumer_id.contains('\0') {
        return Err(EconomyError::InvalidInput {
            field: "consumer_id".to_string(),
            reason: format!("must be 1..={longest} bytes without NUL"),
        });
    }
    Ok(format!("{PREFIX}{consumer_id}"))
}

/// Takes a statement timeout out of the errors, because it may be the event's own fault.
fn separate_timeout<T>(result: TxResult<T>) -> TxResult<std::result::Result<T, String>> {
    match result {
        Ok(value) => Ok(Ok(value)),
        Err(TxFailure::StatementTimeout(message)) => Ok(Err(message)),
        Err(err) => Err(err),
    }
}
