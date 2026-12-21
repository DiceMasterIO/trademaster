//! Bidirectional conversion helpers between Python objects and Trademaster Rust domain types.

use crate::errors::{InvalidInputError, map_err};
use chrono::{DateTime, Utc};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Map, Number, Value};
use std::str::FromStr;
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, CharacterId, ContainerId, CurrencyBucket, CurrencyId,
    FlagId, IdempotencyKey, InstanceId, ListingId, LockKind, LockRef, MetadataPatch, OperatorId,
    ProviderTxId, RealmId, RollbackMode, SpendPriority, TemplateId, TradeId, TxId,
};
use trademaster_risk::RiskFlagStatus;

/// Converts a [`serde_json::Value`] into native Python objects (`dict`, `list`, `int`, `float`, `str`, `bool`, `None`).
pub fn json_to_py(py: Python<'_>, value: &Value) -> PyResult<Py<PyAny>> {
    match value {
        Value::Null => Ok(py.None()),
        Value::Bool(b) => Ok(PyBool::new(py, *b).to_owned().into_any().unbind()),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(i.into_pyobject(py)?.into_any().unbind())
            } else if let Some(u) = n.as_u64() {
                Ok(u.into_pyobject(py)?.into_any().unbind())
            } else if let Some(f) = n.as_f64() {
                Ok(f.into_pyobject(py)?.into_any().unbind())
            } else {
                Err(InvalidInputError::new_err(format!(
                    "unsupported JSON number: {n}"
                )))
            }
        }
        Value::String(s) => Ok(PyString::new(py, s).into_any().unbind()),
        Value::Array(items) => {
            let list = PyList::empty(py);
            for item in items {
                list.append(json_to_py(py, item)?)?;
            }
            Ok(list.into_any().unbind())
        }
        Value::Object(map) => {
            let dict = PyDict::new(py);
            for (k, v) in map {
                dict.set_item(k, json_to_py(py, v)?)?;
            }
            Ok(dict.into_any().unbind())
        }
    }
}

/// Converts a Python object (`dict`, `list`, `int`, `float`, `str`, `bool`, `None`) into [`serde_json::Value`].
pub fn py_to_json(obj: &Bound<'_, PyAny>) -> PyResult<Value> {
    if obj.is_none() {
        return Ok(Value::Null);
    }
    // Check bool BEFORE int because Python's `bool` is a subclass of `int`.
    if obj.is_instance_of::<PyBool>() {
        return Ok(Value::Bool(obj.extract::<bool>()?));
    }
    if obj.is_instance_of::<PyInt>() {
        if let Ok(i) = obj.extract::<i64>() {
            return Ok(Value::Number(Number::from(i)));
        }
        if let Ok(u) = obj.extract::<u64>() {
            return Ok(Value::Number(Number::from(u)));
        }
        return Err(InvalidInputError::new_err(
            "integer out of 64-bit JSON range",
        ));
    }
    if obj.is_instance_of::<PyFloat>() {
        let f = obj.extract::<f64>()?;
        return Number::from_f64(f)
            .map(Value::Number)
            .ok_or_else(|| InvalidInputError::new_err("NaN/Infinity floats are not valid JSON"));
    }
    if let Ok(s) = obj.cast::<PyString>() {
        return Ok(Value::String(s.extract::<String>()?));
    }
    if let Ok(list) = obj.cast::<PyList>() {
        let mut out = Vec::with_capacity(list.len());
        for item in list.iter() {
            out.push(py_to_json(&item)?);
        }
        return Ok(Value::Array(out));
    }
    if let Ok(dict) = obj.cast::<PyDict>() {
        let mut map = Map::with_capacity(dict.len());
        for (k, v) in dict.iter() {
            let key = k.extract::<String>().map_err(|_| {
                InvalidInputError::new_err("JSON object keys must be Python strings")
            })?;
            map.insert(key, py_to_json(&v)?);
        }
        return Ok(Value::Object(map));
    }
    Err(InvalidInputError::new_err(format!(
        "unsupported Python type for JSON conversion: {}",
        obj.get_type().name()?
    )))
}

/// Serializes any Rust value into native Python objects via `serde_json`.
pub fn to_py<T: Serialize>(py: Python<'_>, val: &T) -> PyResult<Py<PyAny>> {
    let json = serde_json::to_value(val)
        .map_err(|e| InvalidInputError::new_err(format!("serialization failed: {e}")))?;
    json_to_py(py, &json)
}

/// Deserializes a Python dict/object into a strongly typed Rust request or token.
pub fn from_py<T: DeserializeOwned>(obj: &Bound<'_, PyAny>, label: &str) -> PyResult<T> {
    let val = py_to_json(obj)?;
    serde_json::from_value(val)
        .map_err(|e| InvalidInputError::new_err(format!("invalid {label}: {e}")))
}

/// Parses an RFC 3339 timestamp string into `DateTime<Utc>`.
pub fn parse_datetime(raw: &str, field: &str) -> PyResult<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|e| InvalidInputError::new_err(format!("invalid RFC3339 `{field}`: {e}")))
}

/// Parses an optional RFC 3339 timestamp string.
pub fn parse_opt_datetime(raw: Option<&str>, field: &str) -> PyResult<Option<DateTime<Utc>>> {
    raw.map(|s| parse_datetime(s, field)).transpose()
}

/// Parses a `RealmId`.
pub fn parse_realm(s: &str) -> PyResult<RealmId> {
    RealmId::new(s).map_err(map_err)
}

/// Parses an `AccountId`.
pub fn parse_account(s: &str) -> PyResult<AccountId> {
    AccountId::new(s).map_err(map_err)
}

/// Parses an optional `CharacterId`.
pub fn parse_opt_char(s: Option<&str>) -> PyResult<Option<CharacterId>> {
    s.map(|v| CharacterId::new(v).map_err(map_err)).transpose()
}

/// Parses a `CurrencyId`.
pub fn parse_currency(s: &str) -> PyResult<CurrencyId> {
    CurrencyId::new(s).map_err(map_err)
}

/// Parses a `TemplateId`.
pub fn parse_template(s: &str) -> PyResult<TemplateId> {
    TemplateId::new(s).map_err(map_err)
}

/// Parses a `ContainerId`.
pub fn parse_container(s: &str) -> PyResult<ContainerId> {
    ContainerId::new(s).map_err(map_err)
}

/// Parses an `IdempotencyKey`.
pub fn parse_idem(s: &str) -> PyResult<IdempotencyKey> {
    IdempotencyKey::new(s).map_err(map_err)
}

/// Parses a `LockRef`.
pub fn parse_lock_ref(s: &str) -> PyResult<LockRef> {
    LockRef::new(s).map_err(map_err)
}

/// Parses a `ProviderTxId`.
pub fn parse_provider_tx(s: &str) -> PyResult<ProviderTxId> {
    ProviderTxId::new(s).map_err(map_err)
}

/// Parses an `InstanceId`.
pub fn parse_instance(s: &str) -> PyResult<InstanceId> {
    InstanceId::from_str(s).map_err(map_err)
}

/// Parses a `TradeId`.
pub fn parse_trade(s: &str) -> PyResult<TradeId> {
    TradeId::from_str(s).map_err(map_err)
}

/// Parses a `ListingId`.
pub fn parse_listing(s: &str) -> PyResult<ListingId> {
    ListingId::from_str(s).map_err(map_err)
}

/// Parses a `TxId`.
pub fn parse_tx(s: &str) -> PyResult<TxId> {
    TxId::from_str(s).map_err(map_err)
}

/// Parses a `FlagId`.
pub fn parse_flag(s: &str) -> PyResult<FlagId> {
    FlagId::from_str(s).map_err(map_err)
}

/// Builds an audited `AdminContext`.
pub fn parse_admin(operator_id: &str, reason: &str) -> PyResult<AdminContext> {
    let op = OperatorId::new(operator_id).map_err(map_err)?;
    AdminContext::new(op, reason).map_err(map_err)
}

/// Parses a `CurrencyBucket` (`"paid"`, `"free"`, `"promo_expiring"`).
pub fn parse_bucket(s: &str) -> PyResult<CurrencyBucket> {
    CurrencyBucket::from_str(s).map_err(map_err)
}

/// Parses a `BindingPolicy` (`"unbound"`, `"bind_on_equip"`, `"account_bound"`, `"character_bound"`).
pub fn parse_binding(s: &str) -> PyResult<BindingPolicy> {
    BindingPolicy::from_str(s).map_err(map_err)
}

/// Parses a `LockKind` (`"mail"`, `"guild_bank"`, `"custom:<tag>"`).
pub fn parse_lock_kind(s: &str) -> PyResult<LockKind> {
    LockKind::parse_db_str(s).map_err(map_err)
}

/// Parses a `SpendPriority` (`"soonest_expiring_first"`, `"free_before_paid"`, `"paid_before_free"`).
pub fn parse_priority(s: &str) -> PyResult<SpendPriority> {
    match s {
        "soonest_expiring_first" => Ok(SpendPriority::SoonestExpiringFirst),
        "free_before_paid" => Ok(SpendPriority::FreeBeforePaid),
        "paid_before_free" => Ok(SpendPriority::PaidBeforeFree),
        other => Err(InvalidInputError::new_err(format!(
            "unknown spend priority `{other}` (expected soonest_expiring_first, free_before_paid, paid_before_free)"
        ))),
    }
}

/// Parses a `MetadataPatch` from mode (`"merge_patch"` or `"replace"`) and JSON value.
pub fn parse_metadata_patch(mode: &str, value: Value) -> PyResult<MetadataPatch> {
    match mode {
        "merge_patch" => Ok(MetadataPatch::MergePatch(value)),
        "replace" => Ok(MetadataPatch::Replace(value)),
        other => Err(InvalidInputError::new_err(format!(
            "unknown metadata patch mode `{other}` (expected merge_patch or replace)"
        ))),
    }
}

/// Parses a `RollbackMode` (`"dry_run"`, `"strict"`, `"compensating"`).
pub fn parse_rollback_mode(s: &str) -> PyResult<RollbackMode> {
    RollbackMode::from_str(s).map_err(map_err)
}

/// Parses a `RiskFlagStatus` (`"open"`, `"investigating"`, `"dismissed"`, `"confirmed"`).
pub fn parse_risk_status(s: &str) -> PyResult<RiskFlagStatus> {
    RiskFlagStatus::from_str(s).map_err(map_err)
}
