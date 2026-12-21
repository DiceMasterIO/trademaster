//! Core economy entities, checked integer math, currency spend-priority splitting,
//! metadata merge-patch, live-patch grandfathering rules, and striped sink helpers.

use crate::error::{EconomyError, Result};
use crate::ids::{
    AccountId, CharacterId, ContainerId, CurrencyId, InstanceId, ListingId, LockRef, OperatorId,
    RealmId, SubjectId, TemplateId, TradeId,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::str::FromStr;

/// Number of striped shards used for high-contention system sink/source accounts.
pub const SYSTEM_SINK_STRIPES: u8 = 32;

/// Checked `i64` addition returning [`EconomyError::Overflow`] on overflow.
pub fn checked_add_i64(a: i64, b: i64, context: &'static str) -> Result<i64> {
    a.checked_add(b).ok_or_else(|| EconomyError::Overflow {
        context: context.to_string(),
    })
}

/// Checked `i64` subtraction returning [`EconomyError::Overflow`] on overflow.
pub fn checked_sub_i64(a: i64, b: i64, context: &'static str) -> Result<i64> {
    a.checked_sub(b).ok_or_else(|| EconomyError::Overflow {
        context: context.to_string(),
    })
}

/// Ownership transfer restriction on an item instance or template.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BindingPolicy {
    /// Freely tradeable across accounts and characters.
    Unbound,
    /// Tradeable until equipped; becomes bound upon equipping.
    BindOnEquip,
    /// May move between characters of the same account, never across accounts.
    AccountBound,
    /// Locked to its owning character (and account).
    CharacterBound,
}

impl BindingPolicy {
    /// Canonical database string representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unbound => "unbound",
            Self::BindOnEquip => "bind_on_equip",
            Self::AccountBound => "account_bound",
            Self::CharacterBound => "character_bound",
        }
    }

    /// Returns the stricter of two binding policies (used when live-patching rules).
    pub const fn stricter(self, other: Self) -> Self {
        if self.rank() >= other.rank() {
            self
        } else {
            other
        }
    }

    const fn rank(self) -> u8 {
        match self {
            Self::Unbound => 0,
            Self::BindOnEquip => 1,
            Self::AccountBound => 2,
            Self::CharacterBound => 3,
        }
    }
}

impl fmt::Display for BindingPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for BindingPolicy {
    type Err = EconomyError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "unbound" => Ok(Self::Unbound),
            "bind_on_equip" => Ok(Self::BindOnEquip),
            "account_bound" => Ok(Self::AccountBound),
            "character_bound" => Ok(Self::CharacterBound),
            other => Err(EconomyError::InvalidInput {
                field: "binding_policy".to_string(),
                reason: format!("unknown binding policy `{other}`"),
            }),
        }
    }
}

/// Reason-tagged item lock category.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LockKind {
    /// Item is escrowed inside an open P2P trade session.
    Trade,
    /// Item is escrowed inside an active auction listing.
    Auction,
    /// Item is attached to an in-game mail delivery.
    Mail,
    /// Item is locked by a guild bank operation.
    GuildBank,
    /// Studio-defined custom lock (`custom:<tag>`).
    Custom(String),
}

impl LockKind {
    /// Serializes to the canonical `TEXT` wire/DB representation.
    pub fn to_db_str(&self) -> String {
        match self {
            Self::Trade => "trade".to_string(),
            Self::Auction => "auction".to_string(),
            Self::Mail => "mail".to_string(),
            Self::GuildBank => "guild_bank".to_string(),
            Self::Custom(tag) => format!("custom:{tag}"),
        }
    }

    /// Parses from the canonical `TEXT` wire/DB representation.
    pub fn parse_db_str(raw: &str) -> Result<Self> {
        match raw {
            "trade" => Ok(Self::Trade),
            "auction" => Ok(Self::Auction),
            "mail" => Ok(Self::Mail),
            "guild_bank" => Ok(Self::GuildBank),
            other => {
                if let Some(tag) = other.strip_prefix("custom:")
                    && !tag.trim().is_empty()
                {
                    return Ok(Self::Custom(tag.trim().to_string()));
                }
                Err(EconomyError::InvalidInput {
                    field: "lock_kind".to_string(),
                    reason: format!("invalid lock kind `{other}`"),
                })
            }
        }
    }
}

/// Active reason-tagged lock on an item instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemLock {
    /// Lock category.
    pub kind: LockKind,
    /// Reference ID owning this lock (e.g. trade ID or custom subsystem token).
    pub lock_ref: LockRef,
    /// Optional TTL so crashed external systems cannot brick items permanently.
    pub expires_at: Option<DateTime<Utc>>,
}

impl ItemLock {
    /// Returns `true` if this lock is still active at authoritative time `now`.
    pub fn is_active_at(&self, now: DateTime<Utc>) -> bool {
        match self.expires_at {
            Some(exp) => exp > now,
            None => true,
        }
    }
}

/// Minimal rigid core representation of an item instance (`ledger.item_instances`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemInstance {
    /// Globally unique UUIDv7 instance identifier.
    pub instance_id: InstanceId,
    /// Realm/league isolation scope.
    pub realm_id: RealmId,
    /// Static item template ID.
    pub template_id: TemplateId,
    /// Owning account (or system/escrow account).
    pub account_id: AccountId,
    /// Optional owning character (null for account-wide banks/escrow).
    pub character_id: Option<CharacterId>,
    /// Logical container (backpack, bank, guild vault, mailbox, etc.).
    pub container_id: ContainerId,
    /// Strictly positive stack quantity (`> 0`).
    pub quantity: i64,
    /// Binding policy currently attached to this instance.
    pub binding_policy: BindingPolicy,
    /// Optional reason-tagged lock.
    pub lock: Option<ItemLock>,
    /// Monotonic optimistic concurrency version.
    pub version: i64,
    /// Opaque studio-owned per-item JSONB attributes.
    pub metadata: Value,
}

impl ItemInstance {
    /// Returns the active lock if one exists and has not expired at `now`.
    pub fn active_lock_at(&self, now: DateTime<Utc>) -> Option<&ItemLock> {
        self.lock.as_ref().filter(|lock| lock.is_active_at(now))
    }

    /// Fails with [`EconomyError::ItemAlreadyLocked`] if locked at `now`.
    pub fn ensure_unlocked(&self, now: DateTime<Utc>) -> Result<()> {
        if let Some(lock) = self.active_lock_at(now) {
            return Err(EconomyError::ItemAlreadyLocked {
                instance_id: self.instance_id,
                lock_kind: lock.kind.clone(),
                lock_ref: lock.lock_ref.to_string(),
            });
        }
        Ok(())
    }
}

/// Mutable template-level live-patch rule for grandfathering safety.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TemplateRule {
    /// Realm scope.
    pub realm_id: RealmId,
    /// Template identifier.
    pub template_id: TemplateId,
    /// Maximum stack size for newly created or growing stacks (`>= 1`).
    pub max_stack_size: i64,
    /// Binding policy enforced on newly minted items and new transfers.
    pub binding_policy: BindingPolicy,
    /// When `true`, new mints/stack growth are blocked while legacy stacks may still split/consume.
    pub retired: bool,
    /// Emergency freeze pausing all transfers/trades of this template.
    pub frozen: bool,
}

/// Validates creating or growing a stack against live-patched template rules.
pub fn validate_new_or_growing_stack(
    rule: Option<&TemplateRule>,
    resulting_qty: i64,
    is_admin_mint: bool,
) -> Result<()> {
    if resulting_qty <= 0 {
        return Err(EconomyError::InvalidInput {
            field: "quantity".to_string(),
            reason: "quantity must be strictly positive".to_string(),
        });
    }
    if let Some(r) = rule {
        if r.frozen && !is_admin_mint {
            return Err(EconomyError::CircuitBreakerActive {
                scope: format!("template:{}", r.template_id),
                reason: "template is frozen".to_string(),
            });
        }
        if r.retired {
            return Err(EconomyError::TemplateRetired {
                template_id: r.template_id.to_string(),
            });
        }
        if resulting_qty > r.max_stack_size {
            return Err(EconomyError::CapExceeded {
                cap: "max_stack_size".to_string(),
                limit: r.max_stack_size,
                current: resulting_qty,
            });
        }
    }
    Ok(())
}

/// Validates splitting or consuming from an existing stack with grandfathering safety.
///
/// Legacy oversized or retired stacks are always allowed to split or be consumed
/// so live patches never trap players in validation errors.
pub fn validate_split_or_consume(
    instance_id: InstanceId,
    existing_qty: i64,
    take_qty: i64,
    allow_full_consume: bool,
) -> Result<i64> {
    if take_qty <= 0 {
        return Err(EconomyError::InvalidInput {
            field: "quantity".to_string(),
            reason: "quantity must be strictly positive".to_string(),
        });
    }
    if take_qty > existing_qty {
        return Err(EconomyError::InsufficientQuantity {
            instance_id,
            required: take_qty,
            available: existing_qty,
        });
    }
    let remaining = checked_sub_i64(existing_qty, take_qty, "split_or_consume")?;
    if !allow_full_consume && remaining == 0 {
        return Err(EconomyError::InvalidInput {
            field: "quantity".to_string(),
            reason: "split quantity must leave at least 1 unit in the source stack".to_string(),
        });
    }
    Ok(remaining)
}

/// Validates whether an item may move to `(target_account, target_character)`,
/// honoring both instance binding and any stricter live-patched template policy.
pub fn validate_transfer_binding(
    item: &ItemInstance,
    target_account: &AccountId,
    target_character: Option<&CharacterId>,
    rule: Option<&TemplateRule>,
) -> Result<()> {
    if let Some(r) = rule
        && r.frozen
    {
        return Err(EconomyError::CircuitBreakerActive {
            scope: format!("template:{}", r.template_id),
            reason: "template is frozen".to_string(),
        });
    }
    let effective_policy = match rule {
        Some(r) => item.binding_policy.stricter(r.binding_policy),
        None => item.binding_policy,
    };
    match effective_policy {
        BindingPolicy::Unbound | BindingPolicy::BindOnEquip => Ok(()),
        BindingPolicy::AccountBound => {
            if &item.account_id != target_account {
                return Err(EconomyError::ItemBound {
                    instance_id: item.instance_id,
                    policy: effective_policy,
                });
            }
            Ok(())
        }
        BindingPolicy::CharacterBound => {
            if &item.account_id != target_account || item.character_id.as_ref() != target_character
            {
                return Err(EconomyError::ItemBound {
                    instance_id: item.instance_id,
                    policy: effective_policy,
                });
            }
            Ok(())
        }
    }
}

/// Currency sub-account bucket for IAP compliance and seasonal tokens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CurrencyBucket {
    /// Purchased with real money (subject to regional IAP & refund rules).
    Paid,
    /// Earned or granted in-game without expiration.
    Free,
    /// Promotional / seasonal bucket that expires at `expires_at`.
    PromoExpiring,
}

impl CurrencyBucket {
    /// Canonical database string representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Paid => "paid",
            Self::Free => "free",
            Self::PromoExpiring => "promo_expiring",
        }
    }
}

impl fmt::Display for CurrencyBucket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for CurrencyBucket {
    type Err = EconomyError;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "paid" => Ok(Self::Paid),
            "free" => Ok(Self::Free),
            "promo_expiring" => Ok(Self::PromoExpiring),
            other => Err(EconomyError::InvalidInput {
                field: "currency_bucket".to_string(),
                reason: format!("unknown currency bucket `{other}`"),
            }),
        }
    }
}

/// Policy controlling how a debit atomically splits across currency buckets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SpendPriority {
    /// Consume expiring buckets soonest-first, then free, then paid.
    #[default]
    SoonestExpiringFirst,
    /// Consume free (and expiring free/promo) before paid.
    FreeBeforePaid,
    /// Consume paid before free/promo.
    PaidBeforeFree,
}

/// Double-entry currency account row (`ledger.currency_accounts`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CurrencyAccount {
    /// Canonical unique key (`player:<realm>:<acct>:<char>:<cur>:<bucket>:<exp>` or `system:...` / `escrow:...`).
    pub account_key: String,
    /// Realm scope.
    pub realm_id: RealmId,
    /// Owning account ID (or `"system"` / `"escrow"`).
    pub account_id: AccountId,
    /// Optional character scope (null for account-wide wallets and system/escrow accounts).
    pub character_id: Option<CharacterId>,
    /// Currency identifier.
    pub currency_id: CurrencyId,
    /// Paid/free/promo bucket classification.
    pub bucket: CurrencyBucket,
    /// Optional expiry timestamp for `PromoExpiring` buckets.
    pub expires_at: Option<DateTime<Utc>>,
    /// Current balance in integer minor units.
    pub balance: i64,
    /// Whether negative balances are permitted (true for system mint sources & debt-enabled clawbacks).
    pub allow_negative: bool,
    /// Optimistic concurrency version.
    pub version: i64,
}

impl CurrencyAccount {
    /// Returns `true` if this bucket is spendable at `now`.
    pub fn is_spendable_at(&self, now: DateTime<Utc>) -> bool {
        match self.expires_at {
            Some(exp) => exp > now,
            None => true,
        }
    }
}

/// Single leg of a balanced double-entry currency posting.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CurrencyPosting {
    /// Target currency account key.
    pub account_key: String,
    /// Signed integer minor-unit delta (`+` credit, `-` debit).
    pub delta: i64,
}

/// Validates that a double-entry posting set is non-empty, contains no zero legs,
/// and sums strictly to zero using checked integer arithmetic.
pub fn validate_balanced_postings(postings: &[CurrencyPosting]) -> Result<()> {
    if postings.len() < 2 {
        return Err(EconomyError::InvalidInput {
            field: "postings".to_string(),
            reason: "double-entry transaction requires at least two posting legs".to_string(),
        });
    }
    let mut sum: i128 = 0;
    for leg in postings {
        if leg.delta == 0 {
            return Err(EconomyError::InvalidInput {
                field: "postings".to_string(),
                reason: format!(
                    "posting leg for `{}` cannot have zero delta",
                    leg.account_key
                ),
            });
        }
        sum += i128::from(leg.delta);
    }
    if sum != 0 {
        return Err(EconomyError::Internal {
            message: format!("unbalanced double-entry postings: net sum = {sum}"),
        });
    }
    Ok(())
}

/// One concrete source-bucket debit planned by [`plan_spend_split`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedSpendLeg {
    /// Source currency account key being debited.
    pub source_account_key: String,
    /// Original currency bucket (`Paid`, `Free`, `PromoExpiring`).
    pub bucket: CurrencyBucket,
    /// Original expiration timestamp (`None` for non-expiring buckets).
    pub expires_at: Option<DateTime<Utc>>,
    /// Strictly positive minor-unit amount debited from this bucket.
    pub amount: i64,
}

/// Plans an atomic debit split across a player's spendable currency sub-accounts
/// according to [`SpendPriority`], preserving source bucket and expiry metadata so
/// transfers and escrow refunds cannot launder expiring or paid currency.
pub fn plan_spend_split(
    accounts: &[CurrencyAccount],
    account_id: &AccountId,
    currency_id: &CurrencyId,
    amount: i64,
    priority: SpendPriority,
    now: DateTime<Utc>,
) -> Result<Vec<PlannedSpendLeg>> {
    if amount <= 0 {
        return Err(EconomyError::InvalidInput {
            field: "amount".to_string(),
            reason: "spend amount must be strictly positive".to_string(),
        });
    }

    let mut eligible: Vec<&CurrencyAccount> = accounts
        .iter()
        .filter(|a| a.balance > 0 && a.is_spendable_at(now))
        .collect();

    fn bucket_rank(acc: &CurrencyAccount, priority: SpendPriority) -> (u8, i64, &str) {
        let exp_key = acc.expires_at.map_or(i64::MAX, |t| t.timestamp_millis());
        let tier = match priority {
            SpendPriority::SoonestExpiringFirst => {
                if acc.expires_at.is_some() {
                    0
                } else if acc.bucket == CurrencyBucket::Free {
                    1
                } else {
                    2
                }
            }
            SpendPriority::FreeBeforePaid => match acc.bucket {
                CurrencyBucket::PromoExpiring => 0,
                CurrencyBucket::Free => 1,
                CurrencyBucket::Paid => 2,
            },
            SpendPriority::PaidBeforeFree => match acc.bucket {
                CurrencyBucket::Paid => 0,
                CurrencyBucket::PromoExpiring => 1,
                CurrencyBucket::Free => 2,
            },
        };
        (tier, exp_key, acc.account_key.as_str())
    }

    eligible.sort_by(|a, b| bucket_rank(a, priority).cmp(&bucket_rank(b, priority)));

    let mut available: i128 = 0;
    for acc in &eligible {
        available += i128::from(acc.balance);
    }
    if available < i128::from(amount) {
        return Err(EconomyError::InsufficientFunds {
            account_id: account_id.to_string(),
            currency_id: currency_id.to_string(),
            required: amount,
            available: i64::try_from(available).unwrap_or(i64::MAX),
        });
    }

    let mut remaining = amount;
    let mut plan = Vec::new();
    for acc in eligible {
        if remaining == 0 {
            break;
        }
        let take = acc.balance.min(remaining);
        if take > 0 {
            plan.push(PlannedSpendLeg {
                source_account_key: acc.account_key.clone(),
                bucket: acc.bucket,
                expires_at: acc.expires_at,
                amount: take,
            });
            remaining -= take;
        }
    }
    Ok(plan)
}

/// Builds the canonical player currency account key using an opaque owner key
/// (a `SubjectId` UUID string in GDPR-safe storage).
pub fn player_currency_account_key(
    realm_id: &RealmId,
    owner_key: &str,
    character_id: Option<&CharacterId>,
    currency_id: &CurrencyId,
    bucket: CurrencyBucket,
    expires_at: Option<DateTime<Utc>>,
) -> String {
    let char_part = character_id.map_or("_", CharacterId::as_str);
    let exp_part =
        expires_at.map_or_else(|| "none".to_string(), |t| t.timestamp_millis().to_string());
    format!(
        "player:{realm_id}:{owner_key}:{char_part}:{currency_id}:{}:{exp_part}",
        bucket.as_str()
    )
}

/// Builds the canonical trade escrow account key.
pub fn escrow_trade_account_key(
    realm_id: &RealmId,
    trade_id: TradeId,
    currency_id: &CurrencyId,
) -> String {
    format!("escrow:{realm_id}:trade:{trade_id}:{currency_id}")
}

/// Builds the canonical auction highest-bid escrow account key.
pub fn escrow_auction_bid_account_key(
    realm_id: &RealmId,
    listing_id: ListingId,
    currency_id: &CurrencyId,
) -> String {
    format!("escrow:{realm_id}:auction_bid:{listing_id}:{currency_id}")
}

/// Builds the canonical auction refundable-deposit escrow account key.
pub fn escrow_auction_deposit_account_key(
    realm_id: &RealmId,
    listing_id: ListingId,
    currency_id: &CurrencyId,
) -> String {
    format!("escrow:{realm_id}:auction_deposit:{listing_id}:{currency_id}")
}

/// Builds the canonical auction delayed-payout-hold escrow account key.
pub fn escrow_auction_payout_account_key(
    realm_id: &RealmId,
    listing_id: ListingId,
    currency_id: &CurrencyId,
) -> String {
    format!("escrow:{realm_id}:auction_payout:{listing_id}:{currency_id}")
}

/// Picks a deterministic or hashed stripe (`0..32`) for a high-contention system account.
pub fn system_sink_stripe(
    realm_id: &RealmId,
    purpose: &str,
    currency_id: &CurrencyId,
    routing_seed: u64,
) -> String {
    let stripe = (routing_seed % u64::from(SYSTEM_SINK_STRIPES)) as u8;
    format!("system:{realm_id}:{purpose}:{currency_id}:{stripe}")
}

/// Audited operator metadata required by every `AdminOps` call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminContext {
    /// Operator or GM identity.
    pub operator_id: OperatorId,
    /// Mandatory human-readable justification recorded in the audit log.
    pub reason: String,
}

impl AdminContext {
    /// Validates and constructs an [`AdminContext`].
    pub fn new(operator_id: OperatorId, reason: impl Into<String>) -> Result<Self> {
        let reason = reason.into();
        if reason.trim().is_empty() {
            return Err(EconomyError::InvalidInput {
                field: "reason".to_string(),
                reason: "admin reason must not be empty".to_string(),
            });
        }
        Ok(Self {
            operator_id,
            reason: reason.trim().to_string(),
        })
    }
}

/// Runtime emergency circuit breakers and account quarantine state per realm.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CircuitBreakers {
    /// Pauses all P2P trade opens, edits, and commits when set.
    pub trading_paused_reason: Option<String>,
    /// Pauses all auction postings, bids, and buyouts when set.
    pub auctions_paused_reason: Option<String>,
    /// Templates currently frozen from player mutations/transfers.
    pub frozen_templates: BTreeSet<TemplateId>,
    /// Quarantined accounts (`account_id -> reason`) blocked from outbound transfers.
    pub quarantined_accounts: BTreeMap<AccountId, String>,
}

impl CircuitBreakers {
    /// Checks whether trading is paused.
    pub fn ensure_trading_open(&self) -> Result<()> {
        if let Some(reason) = &self.trading_paused_reason {
            return Err(EconomyError::CircuitBreakerActive {
                scope: "trading".to_string(),
                reason: reason.clone(),
            });
        }
        Ok(())
    }

    /// Checks whether auctions are paused.
    pub fn ensure_auctions_open(&self) -> Result<()> {
        if let Some(reason) = &self.auctions_paused_reason {
            return Err(EconomyError::CircuitBreakerActive {
                scope: "auctions".to_string(),
                reason: reason.clone(),
            });
        }
        Ok(())
    }

    /// Checks whether `account_id` is quarantined.
    pub fn ensure_account_not_quarantined(&self, account_id: &AccountId) -> Result<()> {
        if let Some(reason) = self.quarantined_accounts.get(account_id) {
            return Err(EconomyError::AccountFrozen {
                account_id: account_id.to_string(),
                reason: reason.clone(),
            });
        }
        Ok(())
    }

    /// Checks whether `template_id` is frozen.
    pub fn ensure_template_not_frozen(&self, template_id: &TemplateId) -> Result<()> {
        if self.frozen_templates.contains(template_id) {
            return Err(EconomyError::CircuitBreakerActive {
                scope: format!("template:{template_id}"),
                reason: "template is frozen".to_string(),
            });
        }
        Ok(())
    }
}

/// Metadata update mode supporting full replace or RFC 7396 merge-patch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", content = "value", rename_all = "snake_case")]
pub enum MetadataPatch {
    /// Replaces the entire metadata JSONB payload.
    Replace(Value),
    /// Recursively merges object keys (`null` removes a key per RFC 7396).
    MergePatch(Value),
}

/// Applies an RFC 7396 JSON Merge Patch to `target`, returning the updated value.
pub fn apply_merge_patch(target: &Value, patch: &Value) -> Value {
    match patch {
        Value::Object(patch_map) => {
            let mut base = match target {
                Value::Object(t) => t.clone(),
                _ => serde_json::Map::new(),
            };
            for (k, v) in patch_map {
                if v.is_null() {
                    base.remove(k);
                } else {
                    let merged = match base.get(k) {
                        Some(existing) => apply_merge_patch(existing, v),
                        None => apply_merge_patch(&Value::Object(serde_json::Map::new()), v),
                    };
                    base.insert(k.clone(), merged);
                }
            }
            Value::Object(base)
        }
        other => other.clone(),
    }
}

/// Applies either [`MetadataPatch::Replace`] or [`MetadataPatch::MergePatch`].
pub fn apply_metadata_patch(existing: &Value, patch: &MetadataPatch) -> Value {
    match patch {
        MetadataPatch::Replace(v) => v.clone(),
        MetadataPatch::MergePatch(p) => apply_merge_patch(existing, p),
    }
}

/// GDPR-compatible pseudonymous identity mapping (`ledger.subject_identities`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubjectIdentity {
    /// Opaque internal UUIDv7 subject ID referenced safely by immutable logs.
    pub subject_id: SubjectId,
    /// Realm scope.
    pub realm_id: RealmId,
    /// External studio account identifier (`None` once GDPR-anonymized).
    pub external_account_id: Option<AccountId>,
    /// Timestamp when external PII was scrubbed, if anonymized.
    pub anonymized_at: Option<DateTime<Utc>>,
}
