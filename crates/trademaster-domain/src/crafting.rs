//! Pure Sans-I/O atomic crafting specifications, multi-stack input consumption planning,
//! catalyst verification, and deterministic RNG result types.

use crate::error::{EconomyError, Result};
use crate::ids::{
    AccountId, CharacterId, ContainerId, CurrencyId, InstanceId, RealmId, TemplateId, TxId,
    reject_nul,
};
use crate::types::{
    BindingPolicy, CurrencyPosting, ItemInstance, SpendPriority, checked_add_i64,
    validate_metadata, validate_split_or_consume,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

/// Input material requirement consuming `total_quantity` across one or more candidate stacks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CraftItemInput {
    /// Expected template ID for every candidate stack.
    pub template_id: TemplateId,
    /// Ordered candidate stack instance IDs owned by the crafter.
    pub instance_ids: Vec<InstanceId>,
    /// Total positive quantity to consume across `instance_ids`.
    pub total_quantity: i64,
}

/// Catalyst or tool required to be owned and unlocked by the crafter without being consumed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CraftCatalyst {
    /// Catalyst item instance ID.
    pub instance_id: InstanceId,
    /// Expected template ID for the catalyst.
    pub required_template_id: TemplateId,
}

/// Currency fee burned to a striped crafting sink during crafting.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CraftCurrencyFee {
    /// Fee currency identifier.
    pub currency_id: CurrencyId,
    /// Strictly positive minor-unit fee amount.
    pub amount: i64,
    /// Bucket spend priority policy.
    pub priority: SpendPriority,
}

/// Pre-resolved item output minted atomically upon successful craft.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CraftOutputSpec {
    /// Output item template identifier.
    pub template_id: TemplateId,
    /// Strictly positive quantity to mint.
    pub quantity: i64,
    /// Binding policy for the minted output.
    pub binding_policy: BindingPolicy,
    /// Target container receiving the crafted item.
    pub container_id: ContainerId,
    /// Opaque JSONB metadata (e.g. deterministic stat rolls derived from `rng_seed`).
    pub metadata: Value,
}

/// Full atomic crafting request.
///
/// Passing a pre-committed `rng_seed` and pre-resolved `outputs` ensures PostgreSQL
/// transient serialization retries (`40001`/`40P01`) never re-roll rare crafting drops.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CraftRequest {
    /// Realm isolation scope.
    pub realm_id: RealmId,
    /// Crafter account.
    pub account_id: AccountId,
    /// Optional crafter character scope.
    pub character_id: Option<CharacterId>,
    /// Recipe identifier logged for telemetry and forensics.
    pub recipe_id: String,
    /// Multi-stack item inputs consumed atomically.
    pub inputs: Vec<CraftItemInput>,
    /// Non-consumed tools/catalysts verified owned & unlocked.
    pub catalysts: Vec<CraftCatalyst>,
    /// Currency fees burned to striped crafting sinks.
    pub currency_fees: Vec<CraftCurrencyFee>,
    /// Output items minted atomically.
    pub outputs: Vec<CraftOutputSpec>,
    /// Optional deterministic RNG seed recorded for audit replay.
    pub rng_seed: Option<String>,
}

impl CraftRequest {
    /// Validates basic structural invariants before touching storage.
    pub fn validate(&self) -> Result<()> {
        if self.recipe_id.trim().is_empty() {
            return Err(EconomyError::InvalidInput {
                field: "recipe_id".to_string(),
                reason: "recipe_id must not be empty".to_string(),
            });
        }
        reject_nul("recipe_id", &self.recipe_id)?;
        if let Some(seed) = &self.rng_seed {
            reject_nul("rng_seed", seed)?;
        }
        self.validate_output_metadata()?;
        let mut tools = BTreeSet::new();
        for catalyst in &self.catalysts {
            if !tools.insert(catalyst.instance_id) {
                return Err(EconomyError::InvalidInput {
                    field: "catalysts".to_string(),
                    reason: format!(
                        "item `{}` cannot satisfy more than one catalyst requirement",
                        catalyst.instance_id
                    ),
                });
            }
        }
        if self.inputs.is_empty() && self.currency_fees.is_empty() {
            return Err(EconomyError::InvalidInput {
                field: "inputs".to_string(),
                reason: "craft request requires at least one item input or currency fee"
                    .to_string(),
            });
        }
        if self.outputs.is_empty() {
            return Err(EconomyError::InvalidInput {
                field: "outputs".to_string(),
                reason: "craft request requires at least one output".to_string(),
            });
        }
        for input in &self.inputs {
            if input.total_quantity <= 0 {
                return Err(EconomyError::InvalidInput {
                    field: "total_quantity".to_string(),
                    reason: "craft input total_quantity must be strictly positive".to_string(),
                });
            }
            if input.instance_ids.is_empty() {
                return Err(EconomyError::InvalidInput {
                    field: "instance_ids".to_string(),
                    reason: "craft input requires at least one candidate instance_id".to_string(),
                });
            }
        }
        for fee in &self.currency_fees {
            if fee.amount <= 0 {
                return Err(EconomyError::InvalidInput {
                    field: "amount".to_string(),
                    reason: "craft currency fee amount must be strictly positive".to_string(),
                });
            }
        }
        for out in &self.outputs {
            if out.quantity <= 0 {
                return Err(EconomyError::InvalidInput {
                    field: "quantity".to_string(),
                    reason: "craft output quantity must be strictly positive".to_string(),
                });
            }
        }
        Ok(())
    }

    /// Bounds the metadata of every output; required before the request is hashed.
    pub fn validate_output_metadata(&self) -> Result<()> {
        self.outputs
            .iter()
            .try_for_each(|out| validate_metadata("metadata", &out.metadata))
    }
}

/// Concrete per-stack consumption leg computed by [`plan_multi_stack_consumption`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CraftConsumptionPlan {
    /// Consumed stack instance ID.
    pub instance_id: InstanceId,
    /// Quantity consumed from this stack (`> 0`).
    pub consume_qty: i64,
    /// Quantity remaining in this stack (`0` means stack is deleted).
    pub remaining_qty: i64,
}

/// Result returned when an atomic craft transaction commits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CraftResult {
    /// Atomic transaction ID grouping all burns, currency fees, and mints.
    pub tx_id: TxId,
    /// Recipe identifier.
    pub recipe_id: String,
    /// Optional deterministic RNG seed carried with the craft.
    pub rng_seed: Option<String>,
    /// Per-stack consumption legs applied.
    pub consumed: Vec<CraftConsumptionPlan>,
    /// Newly minted output item instances.
    pub minted_outputs: Vec<ItemInstance>,
    /// Balanced double-entry currency postings for crafting fees.
    pub currency_postings: Vec<CurrencyPosting>,
}

/// Plans atomic multi-stack consumption across ordered candidate stacks for one [`CraftItemInput`].
///
/// Enforces ownership, character boundary (for character-bound stacks), template match,
/// unlocked status, and grandfather-safe consumption (legacy oversized or retired stacks
/// remain consumable).
pub fn plan_multi_stack_consumption(
    stacks: &[&ItemInstance],
    crafter_account: &AccountId,
    crafter_character: Option<&CharacterId>,
    expected_template: &TemplateId,
    total_quantity: i64,
    now: DateTime<Utc>,
) -> Result<Vec<CraftConsumptionPlan>> {
    if total_quantity <= 0 {
        return Err(EconomyError::InvalidInput {
            field: "total_quantity".to_string(),
            reason: "total_quantity must be strictly positive".to_string(),
        });
    }
    if stacks.is_empty() {
        return Err(EconomyError::InvalidInput {
            field: "instance_ids".to_string(),
            reason: "no candidate stacks supplied".to_string(),
        });
    }

    let mut total_available: i64 = 0;
    for stack in stacks {
        if &stack.account_id != crafter_account {
            return Err(EconomyError::UnauthorizedOwner {
                entity_id: stack.instance_id.to_string(),
                expected_account: stack.account_id.to_string(),
                actual_account: crafter_account.to_string(),
            });
        }
        if let Some(c) = crafter_character
            && stack.character_id.as_ref().is_some_and(|sc| sc != c)
        {
            return Err(EconomyError::ItemBound {
                instance_id: stack.instance_id,
                policy: stack.binding_policy,
            });
        }
        if &stack.template_id != expected_template {
            return Err(EconomyError::InvalidInput {
                field: "template_id".to_string(),
                reason: format!(
                    "stack `{}` has template `{}`, expected `{}`",
                    stack.instance_id, stack.template_id, expected_template
                ),
            });
        }
        stack.ensure_unlocked(now)?;
        total_available = checked_add_i64(total_available, stack.quantity, "craft_input_sum")?;
    }

    if total_available < total_quantity {
        return Err(EconomyError::InsufficientQuantity {
            instance_id: stacks[0].instance_id,
            required: total_quantity,
            available: total_available,
        });
    }

    let mut remaining_needed = total_quantity;
    let mut plan = Vec::new();
    for stack in stacks {
        if remaining_needed == 0 {
            break;
        }
        let take = stack.quantity.min(remaining_needed);
        let left = validate_split_or_consume(stack.instance_id, stack.quantity, take, true)?;
        plan.push(CraftConsumptionPlan {
            instance_id: stack.instance_id,
            consume_qty: take,
            remaining_qty: left,
        });
        remaining_needed -= take;
    }

    Ok(plan)
}
