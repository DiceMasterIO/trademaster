//! Audits of the books: invariant verification, per-account ledger reconciliation, balance
//! checkpoints, and re-basing after ledger history was dropped.
//!
//! Everything runs in SQL over one `REPEATABLE READ` snapshot with the maintenance timeout.

use crate::admin::AdminOps;
use crate::internal::{TxFailure, TxResult};
use crate::migrate::advisory_lock_key;
use crate::stmt;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::postgres::PgRow;
use sqlx::{Postgres, Row, Transaction};
use trademaster_domain::invariants::InvariantViolation;
use trademaster_domain::{
    AdminContext, CurrencyId, EconomyError, EntityRef, EntityType, EscrowLegProblem, EventId,
    EventSource, EventType, InstanceId, InvariantReport, ListingId, RealmId, Result, TradeId, TxId,
};
use uuid::Uuid;

/// Most violations of one kind that a report lists individually.
pub const MAX_LISTED_VIOLATIONS: i64 = 100;

/// Per-(realm, currency) totals recorded by [`AdminOps::write_balance_checkpoints`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BalanceCheckpoint {
    /// Checkpoint UUIDv7 identifier.
    pub checkpoint_id: Uuid,
    /// Realm scope.
    pub realm_id: RealmId,
    /// Currency audited.
    pub currency_id: CurrencyId,
    /// Time of the newest ledger entry summed, or of the checkpoint when there is none.
    pub cutoff_at: DateTime<Utc>,
    /// Net sum across all accounts (must be `0`).
    pub net_account_sum: i64,
    /// Net sum across all ledger entries in the same snapshot, archived ones included (must
    /// be `0`).
    pub net_ledger_sum: i64,
    /// Number of currency accounts summed.
    pub accounts_checked: i32,
}

/// One account whose archived ledger total was, or would be, corrected.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerRebaseAdjustment {
    /// Currency account key.
    pub account_key: String,
    /// Currency identifier.
    pub currency_id: CurrencyId,
    /// Amount added to the archived total: the balance minus everything the ledger explains.
    pub adjustment: i128,
}

/// Result of [`AdminOps::rebase_ledger_totals`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerRebaseReport {
    /// Realm scope.
    pub realm_id: RealmId,
    /// `false` for a dry run.
    pub executed: bool,
    /// Start of the oldest week whose ledger entries are known, if any.
    pub history_starts_at: Option<DateTime<Utc>>,
    /// Accounts older than that whose balance the ledger does not explain.
    pub accounts_adjusted: u64,
    /// Accounts with an unexplained balance although their whole history is known. Never
    /// adjusted: missing history cannot be the reason, so these need an investigation.
    pub accounts_not_eligible: u64,
    /// The largest adjustments, at most [`MAX_LISTED_VIOLATIONS`]. All of them are kept in the
    /// `ledger_rebases` table.
    pub adjustments: Vec<LedgerRebaseAdjustment>,
}

/// Schema-dependent SQL fragments. Audits also run on a schema that is still waiting for its
/// upgrade, where aliases and archived totals do not exist yet.
#[derive(Clone, Copy)]
struct SchemaFeatures {
    escaped_keys: bool,
    archived_totals: bool,
    auctions: bool,
}

impl SchemaFeatures {
    async fn load(engine: &crate::PgEconomy, tx: &mut Transaction<'_, Postgres>) -> TxResult<Self> {
        let row = stmt::query(&engine.sql(
            "SELECT to_regclass('{{S}}.currency_account_key_aliases') IS NOT NULL AS escaped_keys, \
                    to_regclass('{{S}}.ledger_archived_totals') IS NOT NULL AS archived_totals, \
                    to_regclass('{{S}}.auction_listings') IS NOT NULL AS auctions",
        ))
        .fetch_one(&mut **tx)
        .await?;
        Ok(Self {
            escaped_keys: row.try_get("escaped_keys")?,
            archived_totals: row.try_get("archived_totals")?,
            auctions: row.try_get("auctions")?,
        })
    }

    fn key_part(self, column: &str) -> String {
        if self.escaped_keys {
            format!("{{{{S}}}}.account_key_component({column})")
        } else {
            column.to_string()
        }
    }

    /// Key of an escrow account; `scope` is a literal such as `trade`.
    fn escrow_key(self, table: &str, currency_table: &str, scope: &str, id: &str) -> String {
        format!(
            "'escrow:' || {} || ':{scope}:' || {table}.{id}::TEXT || ':' || {}",
            self.key_part(&format!("{table}.realm_id")),
            self.key_part(&format!("{currency_table}.currency_id")),
        )
    }

    /// CTEs `live` (ledger sums with historic keys resolved exactly as `resolve_account_key()`
    /// would, but joined once instead of looked up per row), `totals` (plus archived sums), and
    /// `mismatches` (accounts whose balance differs). Reads the ledger once.
    fn reconciliation(self) -> String {
        let (key, aliases) = if self.escaped_keys {
            (
                "COALESCE(a.new_key, l.account_key)",
                "LEFT JOIN {{S}}.currency_account_key_aliases a \
                   ON a.old_key = l.account_key AND l.occurred_at <= a.rekeyed_at",
            )
        } else {
            ("l.account_key", "")
        };
        let archived = if self.archived_totals {
            "UNION ALL SELECT account_key, currency_id, realm_id, total \
             FROM {{S}}.ledger_archived_totals"
        } else {
            ""
        };
        format!(
            "live AS MATERIALIZED ( \
                SELECT {key} AS account_key, l.currency_id, l.realm_id, \
                       SUM(l.delta) AS total, COUNT(*) AS entries \
                FROM {{{{S}}}}.ledger_entries l {aliases} GROUP BY 1, 2, 3 \
             ), totals AS MATERIALIZED ( \
                SELECT account_key, currency_id, realm_id, SUM(total) AS total \
                FROM (SELECT account_key, currency_id, realm_id, total FROM live {archived}) t \
                GROUP BY 1, 2, 3 \
             ), mismatches AS MATERIALIZED ( \
                SELECT account_key, currency_id, realm_id, \
                       COALESCE(c.balance, 0) AS balance, COALESCE(t.total, 0) AS total \
                FROM {{{{S}}}}.currency_accounts c \
                FULL JOIN totals t USING (account_key, currency_id, realm_id) \
                WHERE COALESCE(c.balance, 0) <> COALESCE(t.total, 0) \
             )"
        )
    }
}

/// Collects violations, listing a bounded number of each kind while counting all.
struct Audit<'t> {
    engine: &'t crate::PgEconomy,
    tx: Transaction<'static, Postgres>,
    report: InvariantReport,
}

impl Audit<'_> {
    fn record(&mut self, found: Vec<InvariantViolation>, total: i64) {
        if let Some(first) = found.first() {
            *self
                .report
                .violation_counts
                .entry(first.kind().to_string())
                .or_insert(0) += u64::try_from(total).unwrap_or(0);
        }
        self.report.violations.extend(found);
    }

    /// Runs a query returning one row per violation, ordered by its first two columns.
    async fn check(
        &mut self,
        violations_sql: &str,
        decode: impl Fn(&PgRow) -> TxResult<InvariantViolation>,
    ) -> TxResult<()> {
        let sql = self.engine.sql(&format!(
            "SELECT v.*, COUNT(*) OVER () AS violations_total FROM ({violations_sql}) v \
             ORDER BY 1, 2 LIMIT {MAX_LISTED_VIOLATIONS}"
        ));
        let rows = stmt::query(&sql).fetch_all(&mut *self.tx).await?;
        let Some(first) = rows.first() else {
            return Ok(());
        };
        let total: i64 = first.try_get("violations_total")?;
        let found = rows.iter().map(decode).collect::<TxResult<Vec<_>>>()?;
        self.record(found, total);
        Ok(())
    }

    async fn count(&mut self, table: &str) -> TxResult<usize> {
        let rows: i64 = stmt::query_scalar(
            &self
                .engine
                .sql(&format!("SELECT COUNT(*) FROM {{{{S}}}}.{table}")),
        )
        .fetch_one(&mut *self.tx)
        .await?;
        Ok(usize::try_from(rows).unwrap_or(0))
    }

    async fn check_items_and_balances(&mut self) -> TxResult<()> {
        self.check(
            "SELECT instance_id, quantity FROM {{S}}.item_instances WHERE quantity <= 0",
            |r| {
                Ok(InvariantViolation::NonPositiveItemQuantity {
                    instance_id: instance(r, "instance_id")?,
                    quantity: r.try_get("quantity")?,
                })
            },
        )
        .await?;
        self.check(
            "SELECT account_key, balance FROM {{S}}.currency_accounts \
             WHERE NOT allow_negative AND balance < 0",
            |r| {
                Ok(InvariantViolation::IllegalNegativeBalance {
                    account_key: r.try_get("account_key")?,
                    balance: r.try_get("balance")?,
                })
            },
        )
        .await?;
        self.check(
            "SELECT realm_id, currency_id, SUM(balance)::TEXT AS net_sum \
             FROM {{S}}.currency_accounts GROUP BY 1, 2 HAVING SUM(balance) <> 0",
            |r| {
                Ok(InvariantViolation::UnbalancedCurrencyAccounts {
                    realm_id: realm(r)?,
                    currency_id: currency(r)?,
                    net_sum: big(r, "net_sum")?,
                })
            },
        )
        .await
    }

    /// Reconciles every account with the ledger, and the ledger with itself, in one scan.
    async fn check_ledger(&mut self, features: SchemaFeatures) -> TxResult<()> {
        let shared = if features.escaped_keys {
            "EXISTS (SELECT 1 FROM {{S}}.currency_account_key_aliases s \
                     WHERE s.new_key = m.account_key AND s.possibly_shared)"
        } else {
            "FALSE"
        };
        let sql = self.engine.sql(&format!(
            "WITH {} \
             SELECT 'entries' AS part, NULL AS account_key, NULL AS currency_id, NULL AS realm_id, \
                    0::BIGINT AS balance, COALESCE(SUM(entries), 0)::TEXT AS total, \
                    FALSE AS possibly_shared, 0::BIGINT AS violations_total \
             FROM live \
             UNION ALL ( \
                SELECT 'net', NULL, currency_id, realm_id, 0, SUM(total)::TEXT, FALSE, \
                       COUNT(*) OVER () \
                FROM totals GROUP BY currency_id, realm_id HAVING SUM(total) <> 0 \
                ORDER BY realm_id, currency_id LIMIT {MAX_LISTED_VIOLATIONS}) \
             UNION ALL \
                SELECT 'account', account_key, currency_id, realm_id, balance, total::TEXT, \
                       {shared}, violations_total \
                FROM (SELECT *, COUNT(*) OVER () AS violations_total FROM mismatches \
                      ORDER BY account_key, currency_id LIMIT {MAX_LISTED_VIOLATIONS}) m",
            features.reconciliation()
        ));
        let rows = stmt::query(&sql).fetch_all(&mut *self.tx).await?;

        let (mut net, mut accounts) = ((Vec::new(), 0), (Vec::new(), 0));
        for r in &rows {
            let total: i64 = r.try_get("violations_total")?;
            match r.try_get::<&str, _>("part")? {
                "entries" => {
                    self.report.ledger_entries_checked =
                        usize::try_from(big(r, "total")?).unwrap_or(0);
                }
                "net" => {
                    net.1 = total;
                    net.0.push(InvariantViolation::UnbalancedLedgerEntries {
                        realm_id: realm(r)?,
                        currency_id: currency(r)?,
                        net_sum: big(r, "total")?,
                    });
                }
                _ => {
                    accounts.1 = total;
                    accounts.0.push(InvariantViolation::AccountLedgerMismatch {
                        realm_id: realm(r)?,
                        currency_id: currency(r)?,
                        account_key: r.try_get("account_key")?,
                        balance: r.try_get("balance")?,
                        ledger_total: big(r, "total")?,
                        possibly_shared: r.try_get("possibly_shared")?,
                    });
                }
            }
        }
        self.record(net.0, net.1);
        self.record(accounts.0, accounts.1);

        if features.escaped_keys {
            let shared: i64 = stmt::query_scalar(&self.engine.sql(
                "SELECT COUNT(DISTINCT new_key) FROM {{S}}.currency_account_key_aliases \
                 WHERE possibly_shared",
            ))
            .fetch_one(&mut *self.tx)
            .await?;
            self.report.possibly_shared_accounts = u64::try_from(shared).unwrap_or(0);
        }
        Ok(())
    }

    async fn check_trades(&mut self, features: SchemaFeatures) -> TxResult<()> {
        self.check(
            "SELECT i.instance_id, COALESCE(i.lock_ref, '') AS lock_ref \
             FROM {{S}}.item_instances i \
             LEFT JOIN {{S}}.trade_sessions t \
               ON t.trade_id::TEXT = i.lock_ref AND t.status = 'open' \
             LEFT JOIN {{S}}.trade_item_offers o \
               ON o.trade_id = t.trade_id AND o.instance_id = i.instance_id \
             WHERE i.lock_kind = 'trade' AND o.instance_id IS NULL",
            |r| {
                Ok(InvariantViolation::OrphanedTradeItemLock {
                    instance_id: instance(r, "instance_id")?,
                    lock_ref: r.try_get("lock_ref")?,
                })
            },
        )
        .await?;
        self.check(
            "SELECT t.trade_id, o.instance_id \
             FROM {{S}}.trade_sessions t \
             JOIN {{S}}.trade_item_offers o ON o.trade_id = t.trade_id \
             LEFT JOIN {{S}}.item_instances i ON i.instance_id = o.instance_id \
             WHERE t.status = 'open' \
               AND (i.instance_id IS NULL OR i.lock_kind IS DISTINCT FROM 'trade' \
                    OR i.lock_ref IS DISTINCT FROM t.trade_id::TEXT)",
            |r| {
                Ok(InvariantViolation::UnlockedTradeOfferItem {
                    trade_id: TradeId::from_uuid(r.try_get("trade_id")?),
                    instance_id: instance(r, "instance_id")?,
                })
            },
        )
        .await?;
        let key = features.escrow_key("e", "e", "trade", "trade_id");
        self.check(
            &format!(
                "SELECT e.trade_id, e.currency_id, e.expected_escrow, \
                        COALESCE(c.balance, 0) AS actual_escrow \
                 FROM (SELECT t.trade_id, t.realm_id, o.currency_id, \
                              SUM(o.amount)::BIGINT AS expected_escrow \
                       FROM {{{{S}}}}.trade_sessions t \
                       JOIN {{{{S}}}}.trade_currency_offers o ON o.trade_id = t.trade_id \
                       WHERE t.status = 'open' \
                       GROUP BY t.trade_id, t.realm_id, o.currency_id) e \
                 LEFT JOIN {{{{S}}}}.currency_accounts c ON c.account_key = {key} \
                 WHERE COALESCE(c.balance, 0) <> e.expected_escrow"
            ),
            |r| {
                Ok(InvariantViolation::EscrowBalanceMismatch {
                    trade_id: TradeId::from_uuid(r.try_get("trade_id")?),
                    currency_id: currency(r)?,
                    expected_escrow: r.try_get("expected_escrow")?,
                    actual_escrow: r.try_get("actual_escrow")?,
                })
            },
        )
        .await
    }

    async fn check_auctions(&mut self, features: SchemaFeatures) -> TxResult<()> {
        self.check(
            "SELECT i.instance_id, COALESCE(i.lock_ref, '') AS lock_ref \
             FROM {{S}}.item_instances i \
             LEFT JOIN {{S}}.auction_listings a \
               ON a.listing_id::TEXT = i.lock_ref AND a.status = 'active' \
              AND a.instance_id = i.instance_id \
             WHERE i.lock_kind = 'auction' AND a.listing_id IS NULL",
            |r| {
                Ok(InvariantViolation::OrphanedAuctionItemLock {
                    instance_id: instance(r, "instance_id")?,
                    lock_ref: r.try_get("lock_ref")?,
                })
            },
        )
        .await?;
        self.check(
            "SELECT a.listing_id, a.instance_id \
             FROM {{S}}.auction_listings a \
             LEFT JOIN {{S}}.item_instances i ON i.instance_id = a.instance_id \
             WHERE a.status = 'active' \
               AND (i.instance_id IS NULL OR i.lock_kind IS DISTINCT FROM 'auction' \
                    OR i.lock_ref IS DISTINCT FROM a.listing_id::TEXT)",
            |r| {
                Ok(InvariantViolation::UnlockedAuctionItem {
                    listing_id: ListingId::from_uuid(r.try_get("listing_id")?),
                    instance_id: instance(r, "instance_id")?,
                })
            },
        )
        .await?;
        self.check(
            &format!(
                "SELECT e.listing_id, e.escrow_kind, e.currency_id, e.expected_escrow, \
                        COALESCE(c.balance, 0) AS actual_escrow \
                 FROM ({}) e \
                 LEFT JOIN {{{{S}}}}.currency_accounts c ON c.account_key = e.account_key \
                 WHERE COALESCE(c.balance, 0) <> e.expected_escrow",
                expected_auction_escrow(features)
            ),
            |r| {
                Ok(InvariantViolation::AuctionEscrowBalanceMismatch {
                    listing_id: ListingId::from_uuid(r.try_get("listing_id")?),
                    escrow_kind: r.try_get("escrow_kind")?,
                    currency_id: currency(r)?,
                    expected_escrow: r.try_get("expected_escrow")?,
                    actual_escrow: r.try_get("actual_escrow")?,
                })
            },
        )
        .await
    }

    /// Checks that everything in escrow can go back where it came from.
    async fn check_escrow_legs(&mut self, features: SchemaFeatures) -> TxResult<()> {
        let mut amounts = String::from(
            "SELECT t.trade_id::TEXT AS holder_id, 'trade' AS kind, x.side, x.currency_id, \
                    COALESCE(o.amount, 0) AS expected \
             FROM {{S}}.trade_sessions t \
             CROSS JOIN LATERAL (SELECT side, currency_id FROM {{S}}.trade_currency_offers WHERE trade_id = t.trade_id \
                                 UNION SELECT side, currency_id FROM {{S}}.trade_currency_escrow_legs \
                                       WHERE trade_id = t.trade_id) x \
             LEFT JOIN {{S}}.trade_currency_offers o \
               ON o.trade_id = t.trade_id AND o.side = x.side AND o.currency_id = x.currency_id \
             WHERE t.status = 'open'",
        );
        let mut legs = String::from(
            "SELECT l.trade_id::TEXT AS holder_id, 'trade' AS kind, l.side, l.currency_id, \
                    l.source_account_key, l.bucket, l.expires_at, l.amount \
             FROM {{S}}.trade_currency_escrow_legs l \
             JOIN {{S}}.trade_sessions t ON t.trade_id = l.trade_id AND t.status = 'open'",
        );
        if features.auctions {
            amounts.push_str(
                " UNION ALL SELECT a.listing_id::TEXT, 'auction_' || k.kind, '', a.currency_id, k.expected \
                  FROM {{S}}.auction_listings a \
                  CROSS JOIN LATERAL (VALUES \
                      ('bid', CASE WHEN a.status = 'active' THEN COALESCE(a.highest_bid, 0) ELSE 0 END), \
                      ('deposit', CASE WHEN a.status = 'active' THEN a.listing_deposit ELSE 0 END), \
                      ('payout', CASE WHEN a.payout_status = 'held' THEN a.payout_amount ELSE 0 END)) AS k(kind, expected) \
                  WHERE k.expected <> 0 OR EXISTS (SELECT 1 FROM {{S}}.auction_escrow_legs l \
                                                   WHERE l.listing_id = a.listing_id AND l.escrow_kind = k.kind)",
            );
            legs.push_str(
                " UNION ALL SELECT l.listing_id::TEXT, 'auction_' || l.escrow_kind, '', a.currency_id, \
                         l.source_account_key, l.bucket, l.expires_at, l.amount \
                  FROM {{S}}.auction_escrow_legs l JOIN {{S}}.auction_listings a USING (listing_id)",
            );
        }
        self.check(
            &format!(
                "SELECT m.holder_id, m.kind, m.currency_id, m.expected::BIGINT AS expected, \
                        COALESCE(l.total, 0)::BIGINT AS recorded \
                 FROM ({amounts}) m \
                 LEFT JOIN (SELECT holder_id, kind, side, currency_id, SUM(amount) AS total \
                            FROM ({legs}) s GROUP BY 1, 2, 3, 4) l \
                   ON l.holder_id = m.holder_id AND l.kind = m.kind AND l.side = m.side \
                  AND l.currency_id = m.currency_id \
                 WHERE m.expected <> COALESCE(l.total, 0)"
            ),
            |r| {
                Ok(InvariantViolation::EscrowLegMismatch {
                    holder_id: r.try_get("holder_id")?,
                    escrow_kind: r.try_get("kind")?,
                    problem: EscrowLegProblem::WrongTotal {
                        currency_id: currency(r)?,
                        expected: r.try_get("expected")?,
                        recorded: r.try_get("recorded")?,
                    },
                })
            },
        )
        .await?;
        self.check(
            &format!(
                "SELECT l.holder_id, l.kind, l.source_account_key \
                 FROM ({legs}) l \
                 LEFT JOIN {{{{S}}}}.currency_accounts c ON c.account_key = l.source_account_key \
                 WHERE l.kind <> 'auction_payout' \
                   AND (c.account_key IS NULL OR c.bucket <> l.bucket \
                        OR date_trunc('milliseconds', c.expires_at) \
                           IS DISTINCT FROM date_trunc('milliseconds', l.expires_at))"
            ),
            |r| {
                Ok(InvariantViolation::EscrowLegMismatch {
                    holder_id: r.try_get("holder_id")?,
                    escrow_kind: r.try_get("kind")?,
                    problem: EscrowLegProblem::NoSuchBucket {
                        account_key: r.try_get("source_account_key")?,
                    },
                })
            },
        )
        .await
    }

    async fn check_orphaned_escrow(&mut self, features: SchemaFeatures) -> TxResult<()> {
        let mut expected = format!(
            "SELECT {} AS account_key \
             FROM {{{{S}}}}.trade_sessions t \
             JOIN {{{{S}}}}.trade_currency_offers o ON o.trade_id = t.trade_id \
             WHERE t.status = 'open'",
            features.escrow_key("t", "o", "trade", "trade_id")
        );
        if features.auctions {
            expected.push_str(&format!(
                " UNION ALL SELECT account_key FROM ({}) a",
                expected_auction_escrow(features)
            ));
        }
        self.check(
            &format!(
                "SELECT c.account_key, c.balance FROM {{{{S}}}}.currency_accounts c \
                 WHERE c.account_key LIKE 'escrow:%' AND c.balance <> 0 \
                   AND NOT EXISTS (SELECT 1 FROM ({expected}) e WHERE e.account_key = c.account_key)"
            ),
            |r| {
                Ok(InvariantViolation::OrphanedEscrowFunds {
                    account_key: r.try_get("account_key")?,
                    balance: r.try_get("balance")?,
                })
            },
        )
        .await
    }
}

/// Every auction escrow account that should hold money, and how much.
fn expected_auction_escrow(features: SchemaFeatures) -> String {
    [
        (
            "auction_bid",
            "a.highest_bid",
            "a.status = 'active' AND a.highest_bid > 0",
        ),
        (
            "auction_deposit",
            "a.listing_deposit",
            "a.status = 'active' AND a.listing_deposit > 0",
        ),
        (
            "auction_payout",
            "a.payout_amount",
            "a.status = 'sold' AND a.payout_status = 'held' AND a.payout_amount > 0",
        ),
    ]
    .map(|(kind, amount, condition)| {
        format!(
            "SELECT a.listing_id, '{kind}'::TEXT AS escrow_kind, a.currency_id, \
                    {} AS account_key, {amount} AS expected_escrow \
             FROM {{{{S}}}}.auction_listings a WHERE {condition}",
            features.escrow_key("a", "a", kind, "listing_id")
        )
    })
    .join(" UNION ALL ")
}

fn instance(row: &PgRow, column: &str) -> TxResult<InstanceId> {
    Ok(InstanceId::from_uuid(row.try_get(column)?))
}

fn realm(row: &PgRow) -> TxResult<RealmId> {
    Ok(RealmId::from_stored(row.try_get::<String, _>("realm_id")?)?)
}

fn currency(row: &PgRow) -> TxResult<CurrencyId> {
    Ok(CurrencyId::from_stored(
        row.try_get::<String, _>("currency_id")?,
    )?)
}

/// Decodes a `NUMERIC` selected as text.
fn big(row: &PgRow, column: &str) -> TxResult<i128> {
    let text: String = row.try_get(column)?;
    text.parse().map_err(|e| {
        TxFailure::Domain(EconomyError::Internal {
            message: format!("unexpected sum `{text}`: {e}"),
        })
    })
}

impl AdminOps<'_> {
    /// Audits the whole schema in one consistent snapshot, without blocking writers.
    ///
    /// Checks that every account's balance equals the sum of its ledger entries (including
    /// those of archived partitions, and under keys used before they were escaped), that
    /// accounts and ledger both net to zero per realm and currency, that no balance or quantity
    /// is illegal, and that item locks and escrow accounts match open trades and listings.
    ///
    /// Reads the retained ledger completely, so it runs under
    /// `maintenance_statement_timeout_ms` per statement. At most [`MAX_LISTED_VIOLATIONS`] of
    /// each kind are listed; `violation_counts` has the full numbers.
    ///
    /// If ledger partitions were dropped before schema version 6, the accounts they touched are
    /// reported as `AccountLedgerMismatch` until an operator settles the matter with
    /// [`Self::rebase_ledger_totals`].
    pub async fn verify_invariants(&self) -> Result<InvariantReport> {
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, _) = self.engine.begin_ledger_snapshot_tx(true).await?;
                let features = SchemaFeatures::load(self.engine, &mut tx).await?;
                let mut audit = Audit {
                    engine: self.engine,
                    tx,
                    report: InvariantReport {
                        items_checked: 0,
                        accounts_checked: 0,
                        ledger_entries_checked: 0,
                        trades_checked: 0,
                        auctions_checked: 0,
                        violations: Vec::new(),
                        violation_counts: std::collections::BTreeMap::new(),
                        possibly_shared_accounts: 0,
                    },
                };
                audit.report.items_checked = audit.count("item_instances").await?;
                audit.report.accounts_checked = audit.count("currency_accounts").await?;
                audit.report.trades_checked = audit.count("trade_sessions").await?;

                audit.check_items_and_balances().await?;
                audit.check_ledger(features).await?;
                audit.check_trades(features).await?;
                if features.auctions {
                    audit.report.auctions_checked = audit.count("auction_listings").await?;
                    audit.check_auctions(features).await?;
                }
                audit.check_escrow_legs(features).await?;
                audit.check_orphaned_escrow(features).await?;
                audit.tx.commit().await?;
                Ok(audit.report)
            })
            .await
    }

    /// Records, per realm and currency, what all accounts and all ledger entries added up to in
    /// one snapshot.
    ///
    /// A checkpoint is evidence for later: it shows since when a currency has been out of
    /// balance. It holds no per-account figures, so it cannot shorten an audit, and
    /// [`Self::verify_invariants`] does not use it. What replaces archived ledger partitions
    /// during an audit is the `ledger_archived_totals` table, maintained when they are
    /// detached.
    ///
    /// Returns an empty list when another node is writing checkpoints.
    pub async fn write_balance_checkpoints(&self) -> Result<Vec<BalanceCheckpoint>> {
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_ledger_snapshot_tx(false).await?;
                let acquired: bool = stmt::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
                    .bind(advisory_lock_key(
                        &self.engine.config.schema,
                        "balance_checkpoints",
                    ))
                    .fetch_one(&mut *tx)
                    .await?;
                if !acquired {
                    tx.commit().await?;
                    return Ok(Vec::new());
                }

                let rows = stmt::query(&self.engine.sql(
                    "WITH ledger AS ( \
                        SELECT realm_id, currency_id, SUM(total) AS total, MAX(newest) AS newest \
                        FROM (SELECT realm_id, currency_id, SUM(delta) AS total, \
                                     MAX(occurred_at) AS newest \
                              FROM {{S}}.ledger_entries GROUP BY 1, 2 \
                              UNION ALL \
                              SELECT realm_id, currency_id, SUM(total), NULL \
                              FROM {{S}}.ledger_archived_totals GROUP BY 1, 2) parts \
                        GROUP BY 1, 2 \
                     ), accounts AS ( \
                        SELECT realm_id, currency_id, SUM(balance) AS total, COUNT(*) AS n \
                        FROM {{S}}.currency_accounts GROUP BY 1, 2 \
                     ) \
                     SELECT realm_id, currency_id, a.total::BIGINT AS net_account_sum, \
                            COALESCE(l.total, 0)::BIGINT AS net_ledger_sum, \
                            LEAST(a.n, 2147483647)::INT AS accounts_checked, \
                            COALESCE(l.newest, $1) AS cutoff_at \
                     FROM accounts a LEFT JOIN ledger l USING (realm_id, currency_id) \
                     ORDER BY realm_id, currency_id",
                ))
                .bind(now)
                .fetch_all(&mut *tx)
                .await?;

                let insert_sql = self.engine.sql(
                    "INSERT INTO {{S}}.balance_checkpoints \
                     (checkpoint_id, realm_id, currency_id, cutoff_at, net_account_sum, net_ledger_sum, accounts_checked, created_at) \
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
                );
                let mut checkpoints = Vec::with_capacity(rows.len());
                for r in &rows {
                    let checkpoint = BalanceCheckpoint {
                        checkpoint_id: EventId::new_v7(now).as_uuid(),
                        realm_id: realm(r)?,
                        currency_id: currency(r)?,
                        cutoff_at: r.try_get("cutoff_at")?,
                        net_account_sum: r.try_get("net_account_sum")?,
                        net_ledger_sum: r.try_get("net_ledger_sum")?,
                        accounts_checked: r.try_get("accounts_checked")?,
                    };
                    stmt::query(&insert_sql)
                        .bind(checkpoint.checkpoint_id)
                        .bind(checkpoint.realm_id.as_str())
                        .bind(checkpoint.currency_id.as_str())
                        .bind(checkpoint.cutoff_at)
                        .bind(checkpoint.net_account_sum)
                        .bind(checkpoint.net_ledger_sum)
                        .bind(checkpoint.accounts_checked)
                        .bind(now)
                        .execute(&mut *tx)
                        .await?;
                    checkpoints.push(checkpoint);
                }
                tx.commit().await?;
                Ok(checkpoints)
            })
            .await
    }

    /// Accepts the current balances of a realm as correct where the ledger history that would
    /// prove them was dropped before schema version 6 started keeping archived totals.
    ///
    /// Such accounts fail [`Self::verify_invariants`] with `AccountLedgerMismatch` for ever,
    /// because nothing in the database says what the dropped rows added up to. To settle it:
    ///
    /// 1. Add up the dropped partitions' archive files per account if they still exist, and
    ///    compare with the reported differences.
    /// 2. Call this with `execute = false` and review the adjustments.
    /// 3. Call it with `execute = true`. The differences are added to `ledger_archived_totals`,
    ///    and each one is kept in `ledger_rebases` with the operator and reason.
    ///
    /// This vouches for balances the ledger cannot explain, so it only touches accounts that
    /// existed before the oldest known ledger week. An account whose whole history is
    /// known is left alone and stays reported.
    ///
    /// # Errors
    /// `InvalidInput` when the adjustments of a currency do not add up to zero. Dropped entries
    /// were balanced, so in that case money appeared or vanished in some other way.
    pub async fn rebase_ledger_totals(
        &self,
        ctx: &AdminContext,
        realm_id: &RealmId,
        execute: bool,
    ) -> Result<LedgerRebaseReport> {
        let corr = self.engine.new_correlation_id();
        self.engine
            .execute_with_retries(|_| async move {
                let (mut tx, now) = self.engine.begin_ledger_snapshot_tx(false).await?;
                let features = SchemaFeatures::load(self.engine, &mut tx).await?;

                let history_starts_at: Option<DateTime<Utc>> = stmt::query_scalar(&self.engine.sql(
                    "SELECT to_timestamp(right(MIN(name), 7), 'IYYY\"w\"IW')::TIMESTAMP AT TIME ZONE 'UTC' \
                     FROM (SELECT partition_name AS name FROM {{S}}.archived_partitions \
                           WHERE parent_table = 'ledger_entries' \
                           UNION ALL \
                           SELECT c.relname::TEXT FROM pg_inherits i \
                           JOIN pg_class c ON c.oid = i.inhrelid \
                           WHERE i.inhparent = '{{S}}.ledger_entries'::REGCLASS) known",
                ))
                .fetch_one(&mut *tx)
                .await?;

                let rebase_id = EventId::new_v7(now).as_uuid();
                // Player keys name the subject; the other accounts carry no creation time.
                let candidates = format!(
                    "WITH {}, candidates AS MATERIALIZED ( \
                        SELECT m.*, m.balance - m.total AS adjustment, \
                               COALESCE(s.created_at < $2, TRUE) AS eligible \
                        FROM mismatches m \
                        LEFT JOIN {{{{S}}}}.currency_accounts c ON c.account_key = m.account_key \
                        LEFT JOIN {{{{S}}}}.subject_identities s ON s.subject_id::TEXT = c.account_id \
                        WHERE m.realm_id = $1)",
                    features.reconciliation()
                );
                let summary_sql = self.engine.sql(&format!(
                    "{candidates} \
                     SELECT currency_id, realm_id, \
                            COUNT(*) FILTER (WHERE eligible) AS eligible, \
                            COUNT(*) FILTER (WHERE NOT eligible) AS not_eligible, \
                            COALESCE(SUM(adjustment) FILTER (WHERE eligible), 0)::TEXT AS net \
                     FROM candidates GROUP BY 1, 2 ORDER BY 1"
                ));
                let mut report = LedgerRebaseReport {
                    realm_id: realm_id.clone(),
                    executed: false,
                    history_starts_at,
                    accounts_adjusted: 0,
                    accounts_not_eligible: 0,
                    adjustments: Vec::new(),
                };
                let mut unbalanced = None;
                for r in &stmt::query(&summary_sql)
                    .bind(realm_id.as_str())
                    .bind(history_starts_at)
                    .fetch_all(&mut *tx)
                    .await?
                {
                    let count = |column| -> TxResult<u64> {
                        Ok(u64::try_from(r.try_get::<i64, _>(column)?).unwrap_or(0))
                    };
                    report.accounts_adjusted += count("eligible")?;
                    report.accounts_not_eligible += count("not_eligible")?;
                    let net = big(r, "net")?;
                    if net != 0 {
                        unbalanced = Some((currency(r)?, net));
                    }
                }

                let list_sql = self.engine.sql(&format!(
                    "{candidates} \
                     SELECT account_key, currency_id, adjustment::TEXT AS adjustment \
                     FROM candidates WHERE eligible \
                     ORDER BY abs(adjustment) DESC, account_key LIMIT {MAX_LISTED_VIOLATIONS}"
                ));
                for r in &stmt::query(&list_sql)
                    .bind(realm_id.as_str())
                    .bind(history_starts_at)
                    .fetch_all(&mut *tx)
                    .await?
                {
                    report.adjustments.push(LedgerRebaseAdjustment {
                        account_key: r.try_get("account_key")?,
                        currency_id: currency(r)?,
                        adjustment: big(r, "adjustment")?,
                    });
                }
                if !execute || report.accounts_adjusted == 0 {
                    tx.rollback().await?;
                    return Ok(report);
                }
                if let Some((currency_id, net)) = unbalanced {
                    return Err(EconomyError::InvalidInput {
                        field: "realm_id".to_string(),
                        reason: format!(
                            "the differences in `{currency_id}` add up to {net} instead of zero, \
                             so dropped ledger partitions do not explain them"
                        ),
                    }
                    .into());
                }

                let record_sql = self.engine.sql(&format!(
                    "{candidates} \
                     INSERT INTO {{{{S}}}}.ledger_rebases \
                        (rebase_id, account_key, currency_id, realm_id, adjustment, operator_id, reason, created_at) \
                     SELECT $3, account_key, currency_id, realm_id, adjustment, $4, $5, $6 \
                     FROM candidates WHERE eligible"
                ));
                stmt::query(&record_sql)
                    .bind(realm_id.as_str())
                    .bind(history_starts_at)
                    .bind(rebase_id)
                    .bind(ctx.operator_id.as_str())
                    .bind(&ctx.reason)
                    .bind(now)
                    .execute(&mut *tx)
                    .await?;
                stmt::query(&self.engine.sql(
                    "INSERT INTO {{S}}.ledger_archived_totals AS t \
                        (account_key, currency_id, realm_id, total, updated_at) \
                     SELECT account_key, currency_id, realm_id, adjustment, created_at \
                     FROM {{S}}.ledger_rebases WHERE rebase_id = $1 \
                     ON CONFLICT (account_key, currency_id, realm_id) DO UPDATE \
                     SET total = t.total + EXCLUDED.total, updated_at = EXCLUDED.updated_at",
                ))
                .bind(rebase_id)
                .execute(&mut *tx)
                .await?;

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
                        EventType::LedgerTotalsRebased,
                        Some(&ctx.reason),
                        None,
                        Some(json!({
                            "rebase_id": rebase_id,
                            "accounts_adjusted": report.accounts_adjusted,
                            "accounts_not_eligible": report.accounts_not_eligible,
                            "history_starts_at": history_starts_at,
                        })),
                        &[EntityRef::new(
                            EntityType::Account,
                            ctx.operator_id.to_string(),
                        )],
                        now,
                    )
                    .await?;
                tx.commit().await?;
                report.executed = true;
                Ok(report)
            })
            .await
    }
}
