//! Python (`PyO3` `abi3-py39`) native extension module for Trademaster.
//!
//! Exposes `MemoryEngine`, `PgEconomy`,
//! `RiskEngine`, and the complete typed exception hierarchy mapped
//! 1-to-1 from [`trademaster_domain::EconomyError`].

mod args;
mod context;
mod convert;
mod errors;
mod memory_py;
mod pg_py;
mod runtime;
mod views;

use memory_py::PyMemoryEngine;
use pg_py::{PyOutboxView, PyPgEconomy, PyRiskEngine};
use pyo3::prelude::*;

/// Panics inside the guard, so that the tests can check what a panic looks like in Python.
#[pyfunction]
#[pyo3(name = "_panic_probe")]
fn panic_probe() -> PyResult<()> {
    errors::guard(|| panic!("probe"))
}

/// Native Python extension entrypoint (`trademaster._trademaster`).
#[pymodule]
fn _trademaster(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add_class::<PyMemoryEngine>()?;
    m.add_class::<PyPgEconomy>()?;
    m.add_class::<PyRiskEngine>()?;
    m.add_class::<PyOutboxView>()?;
    errors::register_exceptions(m)?;
    m.add_function(wrap_pyfunction!(panic_probe, m)?)?;
    Ok(())
}
