//! Pure Sans-I/O LiveOps rollback (3 explicit modes) and IAP chargeback clawback types.

use crate::error::{EconomyError, Result};
use crate::ids::{
    AccountId, CharacterId, CurrencyId, InstanceId, ProviderTxId, RealmId, SubjectId, TxId,
};
use crate::types::CurrencyBucket;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// Explicit execution mode for audited LiveOps transaction rollbacks (`AdminOps::rollback_tx`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RollbackMode {
    /// Read-only blast-radius and downstream-contamination analysis; mutates nothing.
    DryRun,
    /// Aborts if any affected item moved downstream, is locked, or if currency reversal causes debt.
    Strict,
    /// Reverses currency (allowing negative debt on exploiters) and flags moved downstream items as `tainted`.
    Compensating,
}

impl RollbackMode {
    /// Canonical string representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DryRun => "dry_run",
            Self::Strict => "strict",
            Self::Compensating => "compensating",
        }
    }
}

impl fmt::Display for RollbackMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for RollbackMode {
    type Err = EconomyError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "dry_run" | "dry-run" => Ok(Self::DryRun),
            "strict" => Ok(Self::Strict),
            "compensating" => Ok(Self::Compensating),
            other => Err(EconomyError::InvalidInput {
                field: "rollback_mode".to_string(),
                reason: format!("unknown rollback mode `{other}`"),
            }),
        }
    }
}

/// Downstream contamination assessment for a single item touched by a target transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RollbackItemStatus {
    /// Item still sits unlocked with the expected post-tx owner and quantity; cleanly returnable.
    CleanReturnable,
    /// Item was subsequently transferred or traded to a third party.
    MovedDownstream,
    /// Item is currently locked (trade, auction, or custom lock).
    Locked,
    /// Item stack quantity was subsequently split or merged.
    QuantityModified,
    /// Item was subsequently burned or merged away.
    BurnedOrMissing,
}

/// Per-item blast-radius finding inside a [`RollbackReport`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RollbackItemAssessment {
    /// Affected item instance identifier.
    pub instance_id: InstanceId,
    /// Original pre-transaction owner subject ID (GDPR opaque).
    pub original_owner_subject: Option<SubjectId>,
    /// Current post-transaction owner subject ID (if item still exists).
    pub current_owner_subject: Option<SubjectId>,
    /// Downstream contamination status.
    pub status: RollbackItemStatus,
}

/// Per-account currency reversal entry inside a [`RollbackReport`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RollbackCurrencyDelta {
    /// Currency account key being reversed.
    pub account_key: String,
    /// Currency identifier.
    pub currency_id: CurrencyId,
    /// Reversal delta (`-original_delta`).
    pub reversal_delta: i64,
    /// Whether applying `reversal_delta` drives a player account below zero.
    pub would_go_negative: bool,
}

/// Complete dry-run or executed rollback report returned by `AdminOps::rollback_tx`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RollbackReport {
    /// Original transaction ID targeted for rollback.
    pub target_tx_id: TxId,
    /// New compensating transaction ID written when `executed == true`.
    pub rollback_tx_id: Option<TxId>,
    /// Mode used (`dry_run`, `strict`, or `compensating`).
    pub mode: RollbackMode,
    /// True if compensating ledger/item mutations were committed.
    pub executed: bool,
    /// Blast-radius assessment for every item transferred in `target_tx_id`.
    pub items: Vec<RollbackItemAssessment>,
    /// Reversed double-entry currency legs.
    pub currency_reversals: Vec<RollbackCurrencyDelta>,
    /// Downstream items flagged with `{"tainted": true}` in `Compensating` mode.
    pub tainted_items: Vec<InstanceId>,
    /// Non-empty list of blocking issues that would abort `Strict` mode.
    pub blocking_reasons: Vec<String>,
}

/// Recorded external IAP currency grant linked to `provider_tx_id` (`ledger.iap_currency_grants`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IapGrantRecord {
    /// External provider transaction ID (Steam, Apple, Stripe).
    pub provider_tx_id: ProviderTxId,
    /// Realm scope.
    pub realm_id: RealmId,
    /// Ledger transaction ID of the original grant.
    pub tx_id: TxId,
    /// Recipient GDPR pseudonymous subject ID.
    pub subject_id: SubjectId,
    /// Recipient external account ID (for quarantine actions if not anonymized).
    pub account_id: Option<AccountId>,
    /// Optional character scope.
    pub character_id: Option<CharacterId>,
    /// Granted currency identifier.
    pub currency_id: CurrencyId,
    /// Granted currency bucket.
    pub bucket: CurrencyBucket,
    /// Optional bucket expiration.
    pub expires_at: Option<DateTime<Utc>>,
    /// Granted amount in minor units.
    pub amount: i64,
    /// Grant timestamp.
    pub granted_at: DateTime<Utc>,
    /// Clawback timestamp once reversed.
    pub clawed_back_at: Option<DateTime<Utc>>,
}

/// Result of executing an audited IAP chargeback clawback (`AdminOps::execute_chargeback_clawback`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChargebackResult {
    /// External provider transaction ID clawed back.
    pub provider_tx_id: ProviderTxId,
    /// Atomic ledger transaction ID of the clawback.
    pub tx_id: TxId,
    /// Subject whose account was debited.
    pub subject_id: SubjectId,
    /// Currency debited.
    pub currency_id: CurrencyId,
    /// Amount clawed back (`> 0`).
    pub clawed_back_amount: i64,
    /// Resulting balance on the debited account (may be negative if funds were already spent).
    pub resulting_balance: i64,
    /// True if the account was automatically quarantined.
    pub account_quarantined: bool,
}
