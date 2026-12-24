//! Bidirectional conversion helpers between Python objects and Trademaster Rust domain types.

use crate::errors::{argument_error, internal, invalid, map_err};
use chrono::{DateTime, Duration, Utc};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Map, Number, Value};
use std::str::FromStr;
use trademaster_domain::{
    AccountId, AdminContext, AuctionSearchFilter, BindingPolicy, CharacterId, ContainerId,
    CurrencyBucket, CurrencyId, FlagId, IdempotencyKey, InstanceId, ListingId, LockKind, LockRef,
    MetadataPatch, OperatorId, ProviderTxId, RealmId, RollbackMode, SpendPriority, TemplateId,
    TradeId, TxId,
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
                Err(internal(format!("unsupported JSON number: {n}")))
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

/// Deepest container nesting accepted in a JSON value such as item metadata.
const MAX_DEPTH: usize = 64;
/// Requests and tokens wrap metadata of up to [`MAX_DEPTH`] in a few levels of their own.
const MAX_REQUEST_DEPTH: usize = MAX_DEPTH + 8;
/// Bounds the expansion of containers referenced many times over.
const MAX_NODES: usize = 1_000_000;

/// Converts a Python object (`dict`, `list`, `int`, `float`, `str`, `bool`, `None`) into
/// [`serde_json::Value`] without altering it: anything JSON cannot hold exactly is rejected.
///
/// `field` names the argument in the error. Cycles end at the depth limit.
pub fn py_to_json(obj: &Bound<'_, PyAny>, field: &str) -> PyResult<Value> {
    Converter::new(field, MAX_DEPTH).convert(obj, 0)
}

struct Converter<'a> {
    field: &'a str,
    max_depth: usize,
    nodes: usize,
}

impl<'a> Converter<'a> {
    fn new(field: &'a str, max_depth: usize) -> Self {
        Self {
            field,
            max_depth,
            nodes: 0,
        }
    }

    fn reject(&self, reason: impl Into<String>) -> PyErr {
        invalid(self.field, reason)
    }

    fn string(&self, value: &Bound<'_, PyString>) -> PyResult<String> {
        value
            .extract::<String>()
            .map_err(|_| self.reject("strings must be valid Unicode (no lone surrogates)"))
    }

    fn convert(&mut self, obj: &Bound<'_, PyAny>, depth: usize) -> PyResult<Value> {
        self.nodes += 1;
        if self.nodes > MAX_NODES {
            return Err(self.reject(format!("more than {MAX_NODES} values")));
        }
        if obj.is_none() {
            return Ok(Value::Null);
        }
        // `bool` is a subclass of `int`, so it is checked first.
        if let Ok(b) = obj.cast::<PyBool>() {
            return Ok(Value::Bool(b.is_true()));
        }
        if obj.is_instance_of::<PyInt>() {
            if let Ok(i) = obj.extract::<i64>() {
                return Ok(Value::Number(Number::from(i)));
            }
            if let Ok(u) = obj.extract::<u64>() {
                return Ok(Value::Number(Number::from(u)));
            }
            return Err(self.reject("integer out of 64-bit JSON range"));
        }
        if obj.is_instance_of::<PyFloat>() {
            return Number::from_f64(obj.extract::<f64>()?)
                .map(Value::Number)
                .ok_or_else(|| self.reject("NaN/Infinity floats are not valid JSON"));
        }
        if let Ok(s) = obj.cast::<PyString>() {
            return self.string(s).map(Value::String);
        }
        let list = obj.cast::<PyList>().ok();
        let dict = obj.cast::<PyDict>().ok();
        if (list.is_some() || dict.is_some()) && depth >= self.max_depth {
            return Err(self.reject(format!(
                "nested deeper than {} levels (or contains itself)",
                self.max_depth
            )));
        }
        if let Some(list) = list {
            let mut out = Vec::new();
            for item in list.iter() {
                out.push(self.convert(&item, depth + 1)?);
            }
            return Ok(Value::Array(out));
        }
        if let Some(dict) = dict {
            let mut map = Map::new();
            for (k, v) in dict.iter() {
                let key = k
                    .cast::<PyString>()
                    .map_err(|_| self.reject("JSON object keys must be Python strings"))?;
                let key = self.string(key)?;
                if map.insert(key, self.convert(&v, depth + 1)?).is_some() {
                    return Err(self.reject("two dictionary keys have the same text"));
                }
            }
            return Ok(Value::Object(map));
        }
        Err(self.reject(format!(
            "unsupported Python type for JSON conversion: {}",
            obj.get_type().name()?
        )))
    }
}

/// Serializes any Rust value into native Python objects via `serde_json`.
pub fn to_py<T: Serialize>(py: Python<'_>, val: &T) -> PyResult<Py<PyAny>> {
    let json =
        serde_json::to_value(val).map_err(|e| internal(format!("serialization failed: {e}")))?;
    json_to_py(py, &json)
}

fn deserialize<T: DeserializeOwned>(value: Value, label: &str) -> PyResult<T> {
    serde_json::from_value(value).map_err(|e| invalid(label, format!("invalid {label}: {e}")))
}

/// Deserializes a Python dict/object into a strongly typed Rust request or token.
pub fn from_py<T: DeserializeOwned>(obj: &Bound<'_, PyAny>, label: &str) -> PyResult<T> {
    let value = Converter::new(label, MAX_REQUEST_DEPTH).convert(obj, 0)?;
    deserialize(value, label)
}

/// An auction search filter; a missing or `None` `limit` means 50.
pub fn search_filter(obj: &Bound<'_, PyAny>) -> PyResult<AuctionSearchFilter> {
    const LABEL: &str = "AuctionSearchFilter";
    let mut value = Converter::new(LABEL, MAX_REQUEST_DEPTH).convert(obj, 0)?;
    if let Value::Object(map) = &mut value {
        let limit = map.entry("limit").or_insert(Value::Null);
        if limit.is_null() {
            *limit = Value::from(DEFAULT_SEARCH_LIMIT);
        }
    }
    deserialize(value, LABEL)
}

const DEFAULT_SEARCH_LIMIT: u32 = 50;
/// A century: far beyond any real lifetime, and small enough that adding it to a current
/// timestamp cannot overflow.
const MAX_DURATION_SECS: i64 = 100 * 366 * 24 * 60 * 60;

/// The only way a caller's integer becomes a [`Duration`]; `Duration`'s own constructors
/// and timestamp arithmetic panic when out of range.
fn duration(field: &str, value: i64, unit_secs: i64) -> PyResult<Duration> {
    value
        .checked_mul(unit_secs)
        .filter(|secs| secs.unsigned_abs() <= MAX_DURATION_SECS.unsigned_abs())
        .and_then(Duration::try_seconds)
        .ok_or_else(|| invalid(field, "duration is out of range (at most 100 years)"))
}

/// A duration given in seconds.
pub fn seconds_arg(field: &str, value: i64) -> PyResult<Duration> {
    duration(field, value, 1)
}

/// A duration given in hours.
pub fn hours_arg(field: &str, value: i64) -> PyResult<Duration> {
    duration(field, value, 3_600)
}

/// A duration given in days.
pub fn days_arg(field: &str, value: i64) -> PyResult<Duration> {
    duration(field, value, 86_400)
}

/// A settings dict laid over `default`. A misspelled key is an error, not a setting
/// silently left at its default.
pub fn overlay<T: Serialize + DeserializeOwned>(
    obj: &Bound<'_, PyAny>,
    default: &T,
    field: &str,
) -> PyResult<T> {
    let failed = |e: serde_json::Error| invalid(field, e.to_string());
    let mut merged = serde_json::to_value(default).map_err(failed)?;
    let (Value::Object(given), Value::Object(known)) = (py_to_json(obj, field)?, &mut merged)
    else {
        return Err(invalid(field, "expected a dict"));
    };
    for (key, value) in given {
        let slot = known
            .get_mut(&key)
            .ok_or_else(|| invalid(field, format!("unknown key `{key}`")))?;
        *slot = value;
    }
    serde_json::from_value(merged).map_err(failed)
}

/// A `str` argument of a constructor. Methods get the same check from the Python wrapper
/// in `trademaster._errors`, which cannot wrap `__new__`.
pub fn text(obj: &Bound<'_, PyAny>, field: &str) -> PyResult<String> {
    obj.cast::<PyString>()
        .map_err(|_| argument_error(obj.py(), "ArgumentTypeError", field, "must be a str"))?
        .extract::<String>()
        .map_err(|_| {
            argument_error(
                obj.py(),
                "ArgumentValueError",
                field,
                "must be valid Unicode (no lone surrogates)",
            )
        })
}

/// A `bool` argument of a constructor.
pub fn flag(obj: &Bound<'_, PyAny>, field: &str) -> PyResult<bool> {
    obj.cast::<PyBool>()
        .map(|b| b.is_true())
        .map_err(|_| argument_error(obj.py(), "ArgumentTypeError", field, "must be a bool"))
}

/// Parses an RFC 3339 timestamp string into `DateTime<Utc>`.
pub fn parse_datetime(raw: &str, field: &str) -> PyResult<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|e| invalid(field, format!("invalid RFC3339 timestamp: {e}")))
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

/// Parses a `CharacterId`.
pub fn parse_char(s: &str) -> PyResult<CharacterId> {
    CharacterId::new(s).map_err(map_err)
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
        other => Err(invalid(
            "priority",
            format!(
                "unknown spend priority `{other}` (expected soonest_expiring_first, free_before_paid, paid_before_free)"
            ),
        )),
    }
}

/// Parses a `MetadataPatch` from mode (`"merge_patch"` or `"replace"`) and JSON value.
pub fn parse_metadata_patch(mode: &str, value: Value) -> PyResult<MetadataPatch> {
    match mode {
        "merge_patch" => Ok(MetadataPatch::MergePatch(value)),
        "replace" => Ok(MetadataPatch::Replace(value)),
        other => Err(invalid(
            "mode",
            format!("unknown metadata patch mode `{other}` (expected merge_patch or replace)"),
        )),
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
