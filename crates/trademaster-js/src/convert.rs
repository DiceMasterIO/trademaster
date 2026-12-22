//! Conversions between JavaScript values and engine types.
//!
//! Every exported method takes its numbers as [`Num`] and converts them here, so that
//! a fraction, `NaN` or an unsafe integer is refused rather than truncated.

use chrono::{DateTime, Duration, Utc};
use napi::bindgen_prelude::{BigInt, Either};
use napi::{Error, Result, Status};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value, json};
use std::str::FromStr;
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, CharacterId, ContainerId, CurrencyBucket, CurrencyId,
    EconomyError, FlagId, IdempotencyKey, InstanceId, ListingId, LockKind, LockRef, MetadataPatch,
    OperatorId, ProviderTxId, RealmId, RollbackMode, SpendPriority, TemplateId, TradeId, TxId,
};
use trademaster_risk::RiskFlagStatus;

/// A JavaScript `number` or `bigint` argument.
pub(crate) type Num = Either<f64, BigInt>;

/// Largest integer a JavaScript `number` holds exactly.
const MAX_SAFE_INTEGER: i64 = (1 << 53) - 1;

/// Longest duration accepted from a caller (100 years), far inside what date arithmetic allows.
const MAX_DURATION_SECS: i64 = 100 * 365 * 24 * 60 * 60;

/// Prefix of an error message that carries a machine-readable payload for `index.js`.
const ERROR_MARKER: &str = "tm-error:";

/// The JavaScript shape of an engine error: `{ code, message, details, retryable }`.
fn error_payload(err: &EconomyError) -> Value {
    let mut details = match serde_json::to_value(err) {
        Ok(Value::Object(fields)) => fields,
        _ => Map::new(),
    };
    details.remove("code");
    json!({
        "code": err.code(),
        "message": format!("[{}] {}", err.code(), err),
        "details": details,
        "retryable": err.is_retryable(),
    })
}

/// Turns an engine error into a napi error that `index.js` rebuilds as `TradeMasterError`.
pub(crate) fn map_err(err: EconomyError) -> Error {
    let mut payload = error_payload(&err);
    // JSON.parse would round a large integer, so it travels tagged.
    if let Some(details) = payload.get_mut("details").and_then(Value::as_object_mut) {
        for value in details.values_mut() {
            let unsafe_integer = match value.as_i64() {
                Some(n) => !(-MAX_SAFE_INTEGER..=MAX_SAFE_INTEGER).contains(&n),
                None => value.is_u64(),
            };
            if unsafe_integer {
                *value = json!({ "$bigint": value.to_string() });
            }
        }
    }
    Error::new(Status::GenericFailure, format!("{ERROR_MARKER}{payload}"))
}

/// Rewrites the errors a report carries into the shape of a thrown `TradeMasterError`.
fn reshape_errors(value: &mut Value) {
    match value {
        Value::Array(items) => items.iter_mut().for_each(reshape_errors),
        Value::Object(fields) => {
            for (key, field) in fields {
                if matches!(key.as_str(), "error" | "maintenance_error")
                    && let Ok(err) = EconomyError::deserialize(&*field)
                {
                    *field = error_payload(&err);
                } else {
                    reshape_errors(field);
                }
            }
        }
        _ => {}
    }
}

/// [`to_val`] for a sweep, maintenance or archival report, which embeds errors.
pub(crate) fn report<T: Serialize>(v: &T) -> Result<Value> {
    let mut value = to_val(v)?;
    reshape_errors(&mut value);
    Ok(value)
}

/// An `InvalidInput` error for `field`.
pub(crate) fn invalid(field: &str, reason: impl Into<String>) -> Error {
    map_err(EconomyError::InvalidInput {
        field: field.to_string(),
        reason: reason.into(),
    })
}

/// Converts a result to a plain JavaScript value; large integers arrive as `bigint`.
pub(crate) fn to_val<T: Serialize>(v: &T) -> Result<Value> {
    serde_json::to_value(v).map_err(|e| {
        map_err(EconomyError::Internal {
            message: format!("serialization failed: {e}"),
        })
    })
}

/// Deserializes a JavaScript object argument.
pub(crate) fn from_val<T: DeserializeOwned>(v: Value, field: &str) -> Result<T> {
    serde_json::from_value(v).map_err(|e| invalid(field, e.to_string()))
}

/// A safe-integer `number` or an `i64`-sized `bigint`.
pub(crate) fn int(value: Num, field: &str) -> Result<i64> {
    match value {
        Either::A(n) => {
            if n.fract() == 0.0 && n.abs() <= MAX_SAFE_INTEGER as f64 {
                Ok(n as i64)
            } else {
                Err(invalid(
                    field,
                    format!("expected a safe integer or a bigint, got {n}"),
                ))
            }
        }
        Either::B(big) => match big.get_i64() {
            (n, true) => Ok(n),
            _ => Err(invalid(
                field,
                "bigint does not fit in a signed 64-bit integer",
            )),
        },
    }
}

/// [`int`] for an optional argument.
pub(crate) fn opt_int(value: Option<Num>, field: &str) -> Result<Option<i64>> {
    value.map(|v| int(v, field)).transpose()
}

/// An optional non-negative count such as a limit or batch size.
pub(crate) fn opt_count(value: Option<Num>, field: &str) -> Result<Option<u32>> {
    opt_int(value, field)?
        .map(|n| u32::try_from(n).map_err(|_| invalid(field, "must be between 0 and 4294967295")))
        .transpose()
}

/// A duration of `value` units of `unit_secs` seconds each, bounded so it cannot overflow.
pub(crate) fn duration(value: i64, unit_secs: i64, field: &str) -> Result<Duration> {
    value
        .checked_mul(unit_secs)
        .filter(|s| (-MAX_DURATION_SECS..=MAX_DURATION_SECS).contains(s))
        .and_then(Duration::try_seconds)
        .ok_or_else(|| invalid(field, "duration is out of range (at most 100 years)"))
}

/// Parses an RFC3339 timestamp argument.
pub(crate) fn parse_dt(raw: &str, field: &str) -> Result<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw)
        .map(|d| d.with_timezone(&Utc))
        .map_err(|e| invalid(field, format!("invalid RFC3339 timestamp: {e}")))
}

/// [`parse_dt`] for an optional argument.
pub(crate) fn parse_opt_dt(raw: Option<String>, field: &str) -> Result<Option<DateTime<Utc>>> {
    raw.as_deref().map(|s| parse_dt(s, field)).transpose()
}

macro_rules! id_parsers {
    ($($name:ident => $ty:ty, $build:expr;)*) => {$(
        pub(crate) fn $name(s: &str) -> Result<$ty> {
            $build(s).map_err(map_err)
        }
    )*};
}

id_parsers! {
    parse_realm => RealmId, RealmId::new;
    parse_account => AccountId, AccountId::new;
    parse_currency => CurrencyId, CurrencyId::new;
    parse_template => TemplateId, TemplateId::new;
    parse_container => ContainerId, ContainerId::new;
    parse_idem => IdempotencyKey, IdempotencyKey::new;
    parse_lock_ref => LockRef, LockRef::new;
    parse_provider_tx => ProviderTxId, ProviderTxId::new;
    parse_instance => InstanceId, InstanceId::from_str;
    parse_trade => TradeId, TradeId::from_str;
    parse_listing => ListingId, ListingId::from_str;
    parse_tx => TxId, TxId::from_str;
    parse_flag => FlagId, FlagId::from_str;
    parse_lock_kind => LockKind, LockKind::parse_db_str;
    parse_rollback_mode => RollbackMode, RollbackMode::from_str;
    parse_risk_status => RiskFlagStatus, RiskFlagStatus::from_str;
}

pub(crate) fn parse_char(s: &str) -> Result<CharacterId> {
    CharacterId::new(s).map_err(map_err)
}
pub(crate) fn parse_opt_char(s: Option<String>) -> Result<Option<CharacterId>> {
    s.map(|v| CharacterId::new(v).map_err(map_err)).transpose()
}
pub(crate) fn parse_admin(operator_id: &str, reason: &str) -> Result<AdminContext> {
    let op = OperatorId::new(operator_id).map_err(map_err)?;
    AdminContext::new(op, reason).map_err(map_err)
}
pub(crate) fn parse_bucket(s: Option<String>, default: &str) -> Result<CurrencyBucket> {
    CurrencyBucket::from_str(s.as_deref().unwrap_or(default)).map_err(map_err)
}
pub(crate) fn parse_binding(s: Option<String>) -> Result<BindingPolicy> {
    BindingPolicy::from_str(s.as_deref().unwrap_or("unbound")).map_err(map_err)
}
pub(crate) fn parse_opt_binding(s: Option<String>) -> Result<Option<BindingPolicy>> {
    s.map(|v| BindingPolicy::from_str(&v).map_err(map_err))
        .transpose()
}
pub(crate) fn parse_priority(s: Option<String>) -> Result<SpendPriority> {
    match s.as_deref().unwrap_or("soonest_expiring_first") {
        "soonest_expiring_first" => Ok(SpendPriority::SoonestExpiringFirst),
        "free_before_paid" => Ok(SpendPriority::FreeBeforePaid),
        "paid_before_free" => Ok(SpendPriority::PaidBeforeFree),
        other => Err(invalid(
            "priority",
            format!("unknown spend priority `{other}`"),
        )),
    }
}
pub(crate) fn parse_patch(mode: Option<String>, val: Value) -> Result<MetadataPatch> {
    match mode.as_deref().unwrap_or("merge_patch") {
        "merge_patch" => Ok(MetadataPatch::MergePatch(val)),
        "replace" => Ok(MetadataPatch::Replace(val)),
        other => Err(invalid(
            "mode",
            format!("unknown metadata patch mode `{other}`"),
        )),
    }
}
