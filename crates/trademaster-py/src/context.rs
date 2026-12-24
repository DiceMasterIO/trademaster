//! Per-pair resolution of risk [`ContextTags`].

use crate::convert::overlay;
use crate::errors::invalid;
use pyo3::exceptions::{PyException, PyKeyboardInterrupt};
use pyo3::prelude::*;
use pyo3::types::{PyMapping, PyTuple};
use std::collections::HashMap;
use std::thread::ThreadId;
use trademaster_domain::RealmId;
use trademaster_risk::ContextTags;

const FIELD: &str = "context_tags";
const SHAPE: &str = "expected a callable (realm_id, subject_ids) -> dict | None, or a mapping of \
                     (subject_a, subject_b) to dict; to tag every pair alike pass \
                     `lambda realm_id, subject_ids: tags`";

/// Where the tags for one evaluated pair come from.
pub enum Resolver {
    None,
    /// With the thread waiting for the poll, the only one it may run on.
    Callable(Py<PyAny>, ThreadId),
    Pairs(HashMap<[String; 2], ContextTags>),
}

/// Parses one tags dict; `None` means no tags.
fn tags(obj: &Bound<'_, PyAny>) -> PyResult<ContextTags> {
    if obj.is_none() {
        Ok(ContextTags::default())
    } else {
        overlay(obj, &ContextTags::default(), FIELD)
    }
}

fn pair(a: String, b: String) -> [String; 2] {
    let mut pair = [a, b];
    pair.sort();
    pair
}

impl Resolver {
    /// Validates the caller's `context_tags` argument; a mapping is read completely here.
    pub fn new(obj: Option<&Bound<'_, PyAny>>) -> PyResult<Self> {
        let Some(obj) = obj.filter(|o| !o.is_none()) else {
            return Ok(Self::None);
        };
        if obj.is_callable() {
            return Ok(Self::Callable(
                obj.clone().unbind(),
                std::thread::current().id(),
            ));
        }
        let mapping = obj.cast::<PyMapping>().map_err(|_| invalid(FIELD, SHAPE))?;
        let mut pairs = HashMap::new();
        for item in mapping.items()?.iter() {
            let (key, value): (Bound<'_, PyAny>, Bound<'_, PyAny>) = item.extract()?;
            let (a, b) = key
                .cast::<PyTuple>()
                .ok()
                .and_then(|k| k.extract::<(String, String)>().ok())
                .ok_or_else(|| invalid(FIELD, SHAPE))?;
            if pairs.insert(pair(a, b), tags(&value)?).is_some() {
                return Err(invalid(FIELD, "the same pair is listed twice"));
            }
        }
        Ok(Self::Pairs(pairs))
    }

    /// Tags for the subjects of one event.
    ///
    /// An error stops the poll before the event: scoring it without its tags could hold a
    /// payout or quarantine an account wrongly.
    pub fn resolve(&self, realm: &RealmId, subjects: &[String]) -> PyResult<ContextTags> {
        Ok(match self {
            Self::None => ContextTags::default(),
            Self::Pairs(pairs) => match subjects {
                [a, b] => pairs.get(&pair(a.clone(), b.clone())).cloned(),
                _ => None,
            }
            .unwrap_or_default(),
            // An interrupted poll goes on in the background, where nobody expects the callable
            // to be called and the interpreter may be shutting down. It ends here instead.
            Self::Callable(_, caller) if *caller != std::thread::current().id() => {
                return Err(PyKeyboardInterrupt::new_err("poll was interrupted"));
            }
            Self::Callable(callable, _) => Python::attach(|py| {
                callable
                    .bind(py)
                    .call1((realm.as_str(), subjects.to_vec()))
                    .and_then(|out| tags(&out))
                    .map_err(|err| wrap(py, err))
            })?,
        })
    }
}

/// Reports a resolver's exception as `InvalidInputError`, keeping it as the cause.
/// `KeyboardInterrupt` and the like pass through unchanged.
fn wrap(py: Python<'_>, err: PyErr) -> PyErr {
    if !err.is_instance_of::<PyException>(py) {
        return err;
    }
    let wrapped = invalid(FIELD, format!("resolver failed: {err}"));
    wrapped.set_cause(py, Some(err));
    wrapped
}
