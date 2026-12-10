//! Python bindings: exposes the `burmese._native` extension module.

use pyo3::prelude::*;

/// The crate version, re-exported to Python as `burmese.__version__`.
#[pyfunction]
fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(version, m)?)?;
    Ok(())
}
