//! Restricted views (`player()`, `admin()`, ...). The classes live in `trademaster._views`,
//! where each lists the engine methods it forwards.

use pyo3::prelude::*;

/// Wraps `engine` in the view class named `class`.
pub fn view(engine: &Bound<'_, PyAny>, class: &str) -> PyResult<Py<PyAny>> {
    let class = engine.py().import("trademaster._views")?.getattr(class)?;
    Ok(class.call1((engine,))?.unbind())
}
