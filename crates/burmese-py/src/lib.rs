//! Python bindings: exposes the `burmese._native` extension module.

use pyo3::prelude::*;

pub mod client;
pub mod convert;
pub mod dashboard;
pub mod worker;

/// The crate version, re-exported to Python as `burmese.__version__`.
#[pyfunction]
fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(version, m)?)?;
    m.add_function(wrap_pyfunction!(convert::loads, m)?)?;
    m.add_function(wrap_pyfunction!(convert::dumps, m)?)?;
    m.add_function(wrap_pyfunction!(worker::run_worker, m)?)?;
    m.add_class::<dashboard::Dashboard>()?;
    m.add_class::<client::Client>()?;
    m.add("EncodeError", m.py().get_type::<convert::EncodeError>())?;
    Ok(())
}
