//! Core economy entities, checked integer math, currency spend-priority splitting,
//! metadata merge-patch, live-patch grandfathering rules, and striped sink helpers.

use crate::clock::saturating_deadline;
use crate::error::{EconomyError, Result};
use crate::ids::{
    AccountId, CharacterId, ContainerId, CurrencyId, InstanceId, ListingId, LockRef, OperatorId,
    RealmId, SubjectId, TemplateId, TradeId, reject_nul,
};
use chrono::{DateTime, Duration, SubsecRound, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::borrow::Cow;
use std::cmp::Ordering;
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

/// Maximum nesting depth accepted for item metadata (a scalar has depth 0, `{}` has depth 1).
pub const MAX_METADATA_DEPTH: usize = 64;

/// Rejects metadata nested deeper than [`MAX_METADATA_DEPTH`] or containing NUL in any key or
/// string value.
///
/// Walks iteratively, so arbitrarily deep input cannot exhaust the stack. Call it before
/// hashing, patching, or storing caller-supplied JSON.
pub fn validate_metadata(field: &str, value: &Value) -> Result<()> {
    let mut pending: Vec<(&Value, usize)> = vec![(value, 0)];
    while let Some((node, parents)) = pending.pop() {
        if parents >= MAX_METADATA_DEPTH && (node.is_object() || node.is_array()) {
            return Err(EconomyError::InvalidInput {
                field: field.to_string(),
                reason: format!("nesting exceeds {MAX_METADATA_DEPTH} levels"),
            });
        }
        match node {
            Value::String(s) => reject_nul(field, s)?,
            Value::Array(items) => pending.extend(items.iter().map(|v| (v, parents + 1))),
            Value::Object(map) => {
                for (k, v) in map {
                    reject_nul(field, k)?;
                    pending.push((v, parents + 1));
                }
            }
            Value::Null | Value::Bool(_) | Value::Number(_) => {}
        }
    }
    Ok(())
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
    /// Validates a caller-supplied lock kind before it is stored, trimming a custom tag.
    ///
    /// Trade and auction locks belong to their escrow flows and are refused here.
    pub fn for_custom_lock(self) -> Result<Self> {
        match self {
            Self::Trade | Self::Auction => Err(EconomyError::InvalidInput {
                field: "lock_kind".to_string(),
                reason: "use add_trade_item or create_auction to place trade/auction locks"
                    .to_string(),
            }),
            Self::Custom(tag) => {
                let trimmed = tag.trim();
                if trimmed.is_empty() {
                    return Err(EconomyError::InvalidInput {
                        field: "lock_kind".to_string(),
                        reason: "custom lock tag must not be empty".to_string(),
                    });
                }
                reject_nul("lock_kind", trimmed)?;
                Ok(Self::Custom(trimmed.to_string()))
            }
            Self::Mail | Self::GuildBank => Ok(self),
        }
    }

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

/// Fields of a template rule to change; `None` keeps the stored value.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TemplateRulePatch {
    /// New maximum stack size (`>= 1`).
    pub max_stack_size: Option<i64>,
    /// New binding policy.
    pub binding_policy: Option<BindingPolicy>,
    /// New retired flag.
    pub retired: Option<bool>,
    /// New frozen flag.
    pub frozen: Option<bool>,
}

impl TemplateRulePatch {
    /// Rejects a patch that changes nothing or sets an impossible stack size.
    ///
    /// # Errors
    /// `InvalidInput` for `patch` or `max_stack_size`.
    pub fn validate(&self) -> Result<()> {
        if *self == Self::default() {
            return Err(EconomyError::InvalidInput {
                field: "patch".to_string(),
                reason: "no field to change".to_string(),
            });
        }
        if self.max_stack_size.is_some_and(|max| max <= 0) {
            return Err(EconomyError::InvalidInput {
                field: "max_stack_size".to_string(),
                reason: "max_stack_size must be >= 1".to_string(),
            });
        }
        Ok(())
    }

    /// The rule that results from applying this patch to `previous`.
    ///
    /// # Errors
    /// `InvalidInput` when there is no previous rule and the patch does not carry every field.
    pub fn apply(
        &self,
        previous: Option<&TemplateRule>,
        realm_id: &RealmId,
        template_id: &TemplateId,
    ) -> Result<TemplateRule> {
        let (Some(max_stack_size), Some(binding_policy), Some(retired), Some(frozen)) = (
            self.max_stack_size.or(previous.map(|r| r.max_stack_size)),
            self.binding_policy.or(previous.map(|r| r.binding_policy)),
            self.retired.or(previous.map(|r| r.retired)),
            self.frozen.or(previous.map(|r| r.frozen)),
        ) else {
            return Err(EconomyError::InvalidInput {
                field: "patch".to_string(),
                reason: format!(
                    "template `{template_id}` has no rule yet; give every field to create one"
                ),
            });
        };
        Ok(TemplateRule {
            realm_id: realm_id.clone(),
            template_id: template_id.clone(),
            max_stack_size,
            binding_policy,
            retired,
            frozen,
        })
    }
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

/// Rejects items that may never leave their owner's account, such as when listing one for auction
/// before any buyer is known.
pub fn validate_leaves_account(item: &ItemInstance, rule: Option<&TemplateRule>) -> Result<()> {
    if let Some(r) = rule
        && r.frozen
    {
        return Err(EconomyError::CircuitBreakerActive {
            scope: format!("template:{}", r.template_id),
            reason: "template is frozen".to_string(),
        });
    }
    let policy = rule.map_or(item.binding_policy, |r| {
        item.binding_policy.stricter(r.binding_policy)
    });
    match policy {
        BindingPolicy::Unbound | BindingPolicy::BindOnEquip => Ok(()),
        BindingPolicy::AccountBound | BindingPolicy::CharacterBound => {
            Err(EconomyError::ItemBound {
                instance_id: item.instance_id,
                policy,
            })
        }
    }
}

/// Decides whether `character` may equip `item`, binding it.
///
/// Returns `true` when the item must become [`BindingPolicy::CharacterBound`] to `character`, and
/// `false` when it already is, so repeated equips are harmless. An item held in an account-wide
/// container (no character) is claimed by the equipping character. Ownership and lock checks are
/// the caller's responsibility.
pub fn validate_bind_on_equip(
    item: &ItemInstance,
    character: &CharacterId,
    rule: Option<&TemplateRule>,
) -> Result<bool> {
    let held_by_other = item.character_id.as_ref().is_some_and(|c| c != character);
    if item.binding_policy == BindingPolicy::CharacterBound {
        return if item.character_id.as_ref() == Some(character) {
            Ok(false)
        } else {
            Err(EconomyError::ItemBound {
                instance_id: item.instance_id,
                policy: item.binding_policy,
            })
        };
    }
    if held_by_other {
        return Err(EconomyError::InvalidInput {
            field: "character_id".to_string(),
            reason: "item is held by another character of this account".to_string(),
        });
    }
    let effective = rule.map_or(item.binding_policy, |r| {
        item.binding_policy.stricter(r.binding_policy)
    });
    match effective {
        BindingPolicy::BindOnEquip | BindingPolicy::CharacterBound => Ok(true),
        BindingPolicy::Unbound | BindingPolicy::AccountBound => Err(EconomyError::InvalidInput {
            field: "binding_policy".to_string(),
            reason: format!("item with policy `{effective}` does not bind on equip"),
        }),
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

/// Total order in which [`SpendPriority`] debits buckets: tier, then soonest expiry, then key.
pub(crate) fn spend_order(
    priority: SpendPriority,
    a: (CurrencyBucket, Option<DateTime<Utc>>, &str),
    b: (CurrencyBucket, Option<DateTime<Utc>>, &str),
) -> Ordering {
    let rank = |(bucket, expires_at, _): (CurrencyBucket, Option<DateTime<Utc>>, &str)| {
        let tier = match priority {
            SpendPriority::SoonestExpiringFirst => match (expires_at, bucket) {
                (Some(_), _) => 0,
                (None, CurrencyBucket::Free) => 1,
                (None, _) => 2,
            },
            SpendPriority::FreeBeforePaid => match bucket {
                CurrencyBucket::PromoExpiring => 0,
                CurrencyBucket::Free => 1,
                CurrencyBucket::Paid => 2,
            },
            SpendPriority::PaidBeforeFree => match bucket {
                CurrencyBucket::Paid => 0,
                CurrencyBucket::PromoExpiring => 1,
                CurrencyBucket::Free => 2,
            },
        };
        (tier, expires_at.map_or(i64::MAX, |t| t.timestamp_millis()))
    };
    rank(a).cmp(&rank(b)).then_with(|| a.2.cmp(b.2))
}

/// Net amount one wallet can spend at `now`: spendable positive buckets minus every debt.
///
/// `accounts` must hold the buckets of a single `(realm, owner, character, currency)` wallet. A
/// negative bucket counts in full even after its expiry, so the result is negative while the
/// wallet owes more than it holds. [`plan_spend_split`] accepts exactly the amounts up to this.
pub fn wallet_spendable<'a>(
    accounts: impl IntoIterator<Item = &'a CurrencyAccount>,
    now: DateTime<Utc>,
) -> i64 {
    clamp_i64(net_spendable(accounts, now, None))
}

fn net_spendable<'a>(
    accounts: impl IntoIterator<Item = &'a CurrencyAccount>,
    now: DateTime<Utc>,
    must_outlive: Option<DateTime<Utc>>,
) -> i128 {
    accounts
        .into_iter()
        .filter(|a| a.balance < 0 || is_usable(a, now, must_outlive))
        .map(|a| i128::from(a.balance))
        .sum()
}

fn is_usable(
    account: &CurrencyAccount,
    now: DateTime<Utc>,
    must_outlive: Option<DateTime<Utc>>,
) -> bool {
    account.is_spendable_at(now) && must_outlive.is_none_or(|t| account.is_spendable_at(t))
}

fn clamp_i64(value: i128) -> i64 {
    i64::try_from(value).unwrap_or(if value < 0 { i64::MIN } else { i64::MAX })
}

/// How long, in seconds, expiring currency must outlive the deadline of a listing to be bid on it,
/// and the least time a recipient gets when a sale is settled after its money expired.
///
/// Because bids satisfy the former, the latter never adds to the lifetime of money. It only
/// matters for bids placed before this rule existed.
pub const MIN_LATE_PROCEEDS_SECS: i64 = 3_600;

/// When escrowed money was due, settled, and paid out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SettlementTimes {
    /// Deadline of the listing or trade.
    pub deadline: DateTime<Utc>,
    /// When the sale or trade was settled.
    pub settled_at: DateTime<Utc>,
    /// When the recipient is credited: `settled_at`, or the release of a held payout.
    pub credited_at: DateTime<Utc>,
}

/// Expiry of the currency a recipient is paid from escrowed currency expiring at `expires_at`.
///
/// Expiring currency never becomes permanent, and its clock stands still while the engine holds
/// it. A held payout has as long to live from its release as the money had at the sale. When the
/// money had already expired by the time of a late settlement, it had as long as was left at the
/// deadline, but at least [`MIN_LATE_PROCEEDS_SECS`]. Settled in time and not held, it keeps its
/// expiry. The bucket never changes. Refunds must not use this: they return to the original
/// bucket and expiry.
pub fn proceeds_expiry(
    expires_at: Option<DateTime<Utc>>,
    times: &SettlementTimes,
) -> Option<DateTime<Utc>> {
    let expires_at = expires_at?;
    let live_at_settlement = expires_at > times.settled_at;
    if live_at_settlement && times.credited_at <= times.settled_at {
        return Some(expires_at);
    }
    let left = if live_at_settlement {
        expires_at.signed_duration_since(times.settled_at)
    } else {
        expires_at
            .signed_duration_since(times.deadline)
            .max(Duration::seconds(MIN_LATE_PROCEEDS_SECS))
    };
    // Account keys carry milliseconds, so anything finer would not match its own key.
    Some(saturating_deadline(times.credited_at, left).trunc_subsecs(3))
}

/// Expiry a player account key carries in its last component, `None` for permanent buckets.
pub fn account_key_expiry(account_key: &str) -> Option<DateTime<Utc>> {
    let millis = account_key.rsplit(':').next()?.parse().ok()?;
    DateTime::from_timestamp_millis(millis)
}

/// Key of the bucket that differs from player account `account_key` only by expiring at
/// `expires_at`.
pub fn account_key_with_expiry(account_key: &str, expires_at: DateTime<Utc>) -> String {
    let wallet = account_key
        .rsplit_once(':')
        .map_or("", |(wallet, _)| wallet);
    format!("{wallet}:{}", expires_at.timestamp_millis())
}

/// Plans an atomic debit split across a player's spendable currency sub-accounts
/// according to [`SpendPriority`], preserving source bucket and expiry metadata so
/// transfers and escrow refunds cannot launder expiring or paid currency.
///
/// `accounts` must hold the buckets of a single wallet; any debt among them reduces what can be
/// spent (see [`wallet_spendable`]).
pub fn plan_spend_split(
    accounts: &[CurrencyAccount],
    account_id: &AccountId,
    currency_id: &CurrencyId,
    amount: i64,
    priority: SpendPriority,
    now: DateTime<Utc>,
) -> Result<Vec<PlannedSpendLeg>> {
    plan_spend_split_outliving(
        accounts,
        account_id,
        currency_id,
        amount,
        priority,
        now,
        None,
    )
}

/// [`plan_spend_split`] for money that goes into escrow: with `must_outlive` set to the listing
/// or trade deadline, only buckets still spendable at that instant are used, so currency cannot
/// expire while escrowed.
///
/// Debt is charged against the usable buckets only, so a debt is never treated as covered by
/// currency that is about to expire.
pub fn plan_spend_split_outliving(
    accounts: &[CurrencyAccount],
    account_id: &AccountId,
    currency_id: &CurrencyId,
    amount: i64,
    priority: SpendPriority,
    now: DateTime<Utc>,
    must_outlive: Option<DateTime<Utc>>,
) -> Result<Vec<PlannedSpendLeg>> {
    if amount <= 0 {
        return Err(EconomyError::InvalidInput {
            field: "amount".to_string(),
            reason: "spend amount must be strictly positive".to_string(),
        });
    }

    let mut eligible: Vec<&CurrencyAccount> = accounts
        .iter()
        .filter(|a| a.balance > 0 && is_usable(a, now, must_outlive))
        .collect();

    eligible.sort_by(|a, b| {
        spend_order(
            priority,
            (a.bucket, a.expires_at, &a.account_key),
            (b.bucket, b.expires_at, &b.account_key),
        )
    });

    let available = net_spendable(accounts, now, must_outlive);
    if available < i128::from(amount) {
        return Err(EconomyError::InsufficientFunds {
            account_id: account_id.to_string(),
            currency_id: currency_id.to_string(),
            required: amount,
            available: clamp_i64(available),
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

/// Escapes an identifier for use as one `:`-separated component of a currency account key.
///
/// `%` becomes `%25` and `:` becomes `%3A`; every other identifier is returned unchanged, so
/// keys of ordinary identifiers are byte-identical to unescaped ones.
pub fn escape_key_component(raw: &str) -> Cow<'_, str> {
    if raw.contains(['%', ':']) {
        Cow::Owned(raw.replace('%', "%25").replace(':', "%3A"))
    } else {
        Cow::Borrowed(raw)
    }
}

/// Escapes a character identifier; the literal id `_` becomes `%5F` because a bare `_` in a key
/// means "no character".
fn escape_character_component(raw: &str) -> Cow<'_, str> {
    if raw == "_" {
        Cow::Borrowed("%5F")
    } else {
        escape_key_component(raw)
    }
}

fn unescape_key_component(raw: &str) -> Option<String> {
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(at) = rest.find('%') {
        out.push_str(&rest[..at]);
        let tail = &rest[at..];
        let (literal, len) = [("%25", '%'), ("%3A", ':'), ("%5F", '_')]
            .into_iter()
            .find_map(|(code, literal)| tail.starts_with(code).then_some((literal, code.len())))?;
        out.push(literal);
        rest = &tail[len..];
    }
    out.push_str(rest);
    Some(out)
}

/// Components of a player currency account key, as produced by [`player_currency_account_key`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlayerAccountKey {
    /// Realm scope.
    pub realm_id: RealmId,
    /// Opaque owner key (a `SubjectId` UUID string in GDPR-safe storage).
    pub owner_key: String,
    /// Character scope (`None` for account-wide wallets).
    pub character_id: Option<CharacterId>,
    /// Currency identifier.
    pub currency_id: CurrencyId,
    /// Currency bucket.
    pub bucket: CurrencyBucket,
    /// Bucket expiry in Unix milliseconds, the precision keys carry.
    pub expires_at_ms: Option<i64>,
}

/// Parses a key built by [`player_currency_account_key`].
///
/// Fails for system and escrow keys and for ambiguous legacy keys whose identifiers contained an
/// unescaped `:`.
pub fn parse_player_currency_account_key(key: &str) -> Result<PlayerAccountKey> {
    let invalid = || EconomyError::InvalidInput {
        field: "account_key".to_string(),
        reason: format!("`{key}` is not a player currency account key"),
    };
    let parts: Vec<&str> = key.split(':').collect();
    let ["player", realm, owner, character, currency, bucket, expiry] = parts.as_slice() else {
        return Err(invalid());
    };
    let text = |raw: &str| unescape_key_component(raw).ok_or_else(invalid);
    Ok(PlayerAccountKey {
        realm_id: RealmId::from_stored(text(realm)?)?,
        owner_key: text(owner)?,
        character_id: match *character {
            "_" => None,
            c => Some(CharacterId::from_stored(text(c)?)?),
        },
        currency_id: CurrencyId::from_stored(text(currency)?)?,
        bucket: bucket.parse()?,
        expires_at_ms: match *expiry {
            "none" => None,
            ms => Some(ms.parse().map_err(|_| invalid())?),
        },
    })
}

/// Returns `true` for keys of player wallets, as opposed to system and escrow accounts.
pub fn is_player_account_key(key: &str) -> bool {
    key.starts_with("player:")
}

/// Returns `true` for keys of trade and auction escrow accounts.
pub fn is_escrow_account_key(key: &str) -> bool {
    key.starts_with("escrow:")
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
    let realm = escape_key_component(realm_id.as_str());
    let owner = escape_key_component(owner_key);
    let char_part = character_id.map_or(Cow::Borrowed("_"), |c| {
        escape_character_component(c.as_str())
    });
    let currency = escape_key_component(currency_id.as_str());
    let exp_part =
        expires_at.map_or_else(|| "none".to_string(), |t| t.timestamp_millis().to_string());
    format!(
        "player:{realm}:{owner}:{char_part}:{currency}:{}:{exp_part}",
        bucket.as_str()
    )
}

fn escrow_key(
    realm_id: &RealmId,
    purpose: &str,
    owner: impl fmt::Display,
    currency_id: &CurrencyId,
) -> String {
    let realm = escape_key_component(realm_id.as_str());
    let currency = escape_key_component(currency_id.as_str());
    format!("escrow:{realm}:{purpose}:{owner}:{currency}")
}

/// Builds the canonical trade escrow account key.
pub fn escrow_trade_account_key(
    realm_id: &RealmId,
    trade_id: TradeId,
    currency_id: &CurrencyId,
) -> String {
    escrow_key(realm_id, "trade", trade_id, currency_id)
}

/// Builds the canonical auction highest-bid escrow account key.
pub fn escrow_auction_bid_account_key(
    realm_id: &RealmId,
    listing_id: ListingId,
    currency_id: &CurrencyId,
) -> String {
    escrow_key(realm_id, "auction_bid", listing_id, currency_id)
}

/// Builds the canonical auction refundable-deposit escrow account key.
pub fn escrow_auction_deposit_account_key(
    realm_id: &RealmId,
    listing_id: ListingId,
    currency_id: &CurrencyId,
) -> String {
    escrow_key(realm_id, "auction_deposit", listing_id, currency_id)
}

/// Builds the canonical auction delayed-payout-hold escrow account key.
pub fn escrow_auction_payout_account_key(
    realm_id: &RealmId,
    listing_id: ListingId,
    currency_id: &CurrencyId,
) -> String {
    escrow_key(realm_id, "auction_payout", listing_id, currency_id)
}

/// Picks a deterministic or hashed stripe (`0..32`) for a high-contention system account.
pub fn system_sink_stripe(
    realm_id: &RealmId,
    purpose: &str,
    currency_id: &CurrencyId,
    routing_seed: u64,
) -> String {
    let stripe = (routing_seed % u64::from(SYSTEM_SINK_STRIPES)) as u8;
    let realm = escape_key_component(realm_id.as_str());
    let purpose = escape_key_component(purpose);
    let currency = escape_key_component(currency_id.as_str());
    format!("system:{realm}:{purpose}:{currency}:{stripe}")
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
        reject_nul("reason", &reason)?;
        Ok(Self {
            operator_id,
            reason: reason.trim().to_string(),
        })
    }
}

/// Runtime emergency circuit breakers and account quarantine state per realm.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CircuitBreakers {
    /// Pauses all P2P trade opens, edits, and commits, and direct transfers of items and
    /// currency between accounts, when set.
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

    /// Checks whether a direct transfer may proceed: moves within one account always may, while
    /// moves between accounts stop together with trading.
    pub fn ensure_transfer_open(&self, from: &AccountId, to: &AccountId) -> Result<()> {
        if from == to {
            Ok(())
        } else {
            self.ensure_trading_open()
        }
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
    /// `true` while cached responses and rejected attempts may still contain the external
    /// identifier of an erased player. Maintenance finishes the erasure.
    #[serde(default)]
    pub erasure_pending: bool,
}
