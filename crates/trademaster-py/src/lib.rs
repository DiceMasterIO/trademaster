//! Python (`PyO3` `abi3-py39`) native extension module for Trademaster.
//!
//! Exposes [`MemoryEngine`](memory_py::PyMemoryEngine), [`PgEconomy`](pg_py::PyPgEconomy),
//! [`RiskEngine`](pg_py::PyRiskEngine), and the complete typed exception hierarchy mapped
//! 1-to-1 from [`trademaster_domain::EconomyError`].

mod convert;
mod errors;
mod memory_py;
mod pg_py;

use memory_py::PyMemoryEngine;
use pg_py::{PyPgEconomy, PyRiskEngine};
use pyo3::prelude::*;

/// Native Python extension entrypoint (`trademaster._trademaster`).
#[pymodule]
fn _trademaster(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add_class::<PyMemoryEngine>()?;
    m.add_class::<PyPgEconomy>()?;
    m.add_class::<PyRiskEngine>()?;
    errors::register_exceptions(m)?;
    Ok(())
}
