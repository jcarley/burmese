//! Python <-> JSON conversion with kombu's special types.
//!
//! kombu's JSON serializer encodes a few non-JSON types as
//! `{"__type__": <marker>, "__value__": <value>}`; see `kombu/utils/json.py`.
//! The encodings here match kombu 5.3+ exactly:
//!
//! | Python | marker | `__value__` |
//! |---|---|---|
//! | `datetime.datetime` | `datetime` | `isoformat()` |
//! | `datetime.date` | `date` | `isoformat()` |
//! | `datetime.time` | `time` | `isoformat()` |
//! | `decimal.Decimal` | `decimal` | `str(d)` |
//! | `uuid.UUID` | `uuid` | `{"hex": u.hex}` |
//! | `bytes` (UTF-8) | `bytes` | the decoded string |
//! | `bytes` (other) | `base64` | base64 string |
//!
//! Decoding mirrors kombu's `object_hook`: an object whose keys are exactly
//! `{"__type__", "__value__"}` is decoded by marker, and an unknown marker is a
//! `ValueError`.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple, PyType,
};
use serde_json::{Map, Number, Value};

pyo3::create_exception!(
    burmese._native,
    EncodeError,
    PyTypeError,
    "Raised by `dumps` for an object the kombu JSON codec cannot encode."
);

const TYPE_KEY: &str = "__type__";
const VALUE_KEY: &str = "__value__";

/// Maximum nesting of JSON arrays/objects that `dumps` produces.
///
/// `serde_json` (so `loads` and the Rust side) parses at most 127 levels. A
/// value is usually embedded before it is parsed again: a task result inside
/// the result meta object (+1), an argument inside the `[args, kwargs, embed]`
/// body (+2). Capping at 127 - 2 keeps every embedded value readable. The cap
/// also stops recursion on a self-referencing container (Python's `json`
/// raises on those too).
pub const MAX_DEPTH: usize = 125;

/// The depth of a container nested one level below `depth`.
fn nest(depth: usize) -> PyResult<usize> {
    if depth >= MAX_DEPTH {
        return Err(EncodeError::new_err(format!(
            "Object is nested deeper than {MAX_DEPTH} levels (or contains a circular reference)"
        )));
    }
    Ok(depth + 1)
}

static DATETIME: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static DATE: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static TIME: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static DECIMAL: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static UUID: PyOnceLock<Py<PyType>> = PyOnceLock::new();

fn datetime_type(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    DATETIME.import(py, "datetime", "datetime")
}
fn date_type(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    DATE.import(py, "datetime", "date")
}
fn time_type(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    TIME.import(py, "datetime", "time")
}
fn decimal_type(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    DECIMAL.import(py, "decimal", "Decimal")
}
fn uuid_type(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    UUID.import(py, "uuid", "UUID")
}

fn special(marker: &str, value: Value) -> Value {
    let mut m = Map::with_capacity(2);
    m.insert(TYPE_KEY.to_owned(), Value::String(marker.to_owned()));
    m.insert(VALUE_KEY.to_owned(), value);
    Value::Object(m)
}

fn unsupported(obj: &Bound<'_, PyAny>) -> PyErr {
    let ty = obj
        .get_type()
        .name()
        .map(|n| n.to_string())
        .unwrap_or_else(|_| "?".to_owned());
    EncodeError::new_err(format!("Object of type {ty} is not JSON serializable"))
}

fn isoformat(obj: &Bound<'_, PyAny>) -> PyResult<Value> {
    Ok(Value::String(
        obj.call_method0("isoformat")?.extract::<String>()?,
    ))
}

/// Convert a Python object to a JSON value, kombu-style. Unsupported objects
/// raise [`EncodeError`].
pub fn py_to_value(obj: &Bound<'_, PyAny>) -> PyResult<Value> {
    to_value(obj, 0)
}

/// `depth` is the number of JSON containers enclosing `obj`.
fn to_value(obj: &Bound<'_, PyAny>, depth: usize) -> PyResult<Value> {
    let py = obj.py();
    if obj.is_none() {
        return Ok(Value::Null);
    }
    // bool before int: `True` is an `int` too.
    if let Ok(b) = obj.cast::<PyBool>() {
        return Ok(Value::Bool(b.is_true()));
    }
    if obj.is_instance_of::<PyInt>() {
        if let Ok(i) = obj.extract::<i64>() {
            return Ok(Value::Number(i.into()));
        }
        if let Ok(u) = obj.extract::<u64>() {
            return Ok(Value::Number(u.into()));
        }
        return Err(EncodeError::new_err(
            "Integer is out of range for JSON encoding (must fit in 64 bits)",
        ));
    }
    if let Ok(f) = obj.cast::<PyFloat>() {
        return Number::from_f64(f.value())
            .map(Value::Number)
            .ok_or_else(|| {
                EncodeError::new_err("Out of range float values are not JSON compliant")
            });
    }
    if let Ok(s) = obj.cast::<PyString>() {
        return s
            .to_str()
            .map(|s| Value::String(s.to_owned()))
            .map_err(|e| EncodeError::new_err(format!("String is not valid UTF-8: {e}")));
    }
    if let Ok(d) = obj.cast::<PyDict>() {
        let depth = nest(depth)?;
        let mut map = Map::with_capacity(d.len());
        for (k, v) in d.iter() {
            let Ok(key) = k.cast::<PyString>() else {
                return Err(EncodeError::new_err(format!(
                    "Dict keys must be str, not {}",
                    k.get_type().name()?
                )));
            };
            let key = key
                .to_str()
                .map_err(|e| EncodeError::new_err(format!("Key is not valid UTF-8: {e}")))?;
            map.insert(key.to_owned(), to_value(&v, depth)?);
        }
        return Ok(Value::Object(map));
    }
    if let Ok(l) = obj.cast::<PyList>() {
        let depth = nest(depth)?;
        return l
            .iter()
            .map(|v| to_value(&v, depth))
            .collect::<PyResult<_>>()
            .map(Value::Array);
    }
    if let Ok(t) = obj.cast::<PyTuple>() {
        let depth = nest(depth)?;
        return t
            .iter()
            .map(|v| to_value(&v, depth))
            .collect::<PyResult<_>>()
            .map(Value::Array);
    }
    // Special types become one JSON object (two levels for uuid's `{"hex": ..}`).
    // datetime before date: `datetime` is a subclass of `date`.
    if obj.is_instance(datetime_type(py)?)? {
        nest(depth)?;
        return Ok(special("datetime", isoformat(obj)?));
    }
    if obj.is_instance(date_type(py)?)? {
        nest(depth)?;
        return Ok(special("date", isoformat(obj)?));
    }
    if obj.is_instance(time_type(py)?)? {
        nest(depth)?;
        return Ok(special("time", isoformat(obj)?));
    }
    if obj.is_instance(decimal_type(py)?)? {
        nest(depth)?;
        return Ok(special(
            "decimal",
            Value::String(obj.str()?.to_str()?.to_owned()),
        ));
    }
    if obj.is_instance(uuid_type(py)?)? {
        nest(nest(depth)?)?;
        let hex: String = obj.getattr("hex")?.extract()?;
        let mut m = Map::with_capacity(1);
        m.insert("hex".to_owned(), Value::String(hex));
        return Ok(special("uuid", Value::Object(m)));
    }
    if obj.is_instance_of::<PyBytes>() || obj.is_instance_of::<PyByteArray>() {
        nest(depth)?;
        let raw: Vec<u8> = obj.extract()?;
        return Ok(match String::from_utf8(raw) {
            Ok(s) => special("bytes", Value::String(s)),
            Err(e) => special("base64", Value::String(BASE64.encode(e.into_bytes()))),
        });
    }
    Err(unsupported(obj))
}

/// Convert a JSON value to a Python object, decoding kombu's special types.
pub fn value_to_py(py: Python<'_>, value: &Value) -> PyResult<Py<PyAny>> {
    Ok(match value {
        Value::Null => py.None(),
        Value::Bool(b) => PyBool::new(py, *b).to_owned().into_any().unbind(),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                i.into_pyobject(py)?.into_any().unbind()
            } else if let Some(u) = n.as_u64() {
                u.into_pyobject(py)?.into_any().unbind()
            } else {
                let f = n
                    .as_f64()
                    .ok_or_else(|| PyValueError::new_err(format!("Invalid JSON number {n}")))?;
                PyFloat::new(py, f).into_any().unbind()
            }
        }
        Value::String(s) => PyString::new(py, s).into_any().unbind(),
        Value::Array(items) => {
            let list = PyList::empty(py);
            for item in items {
                list.append(value_to_py(py, item)?)?;
            }
            list.into_any().unbind()
        }
        Value::Object(map) => {
            if map.len() == 2
                && let (Some(marker), Some(inner)) = (map.get(TYPE_KEY), map.get(VALUE_KEY))
            {
                return decode_special(py, marker, inner);
            }
            let dict = PyDict::new(py);
            for (k, v) in map {
                dict.set_item(k, value_to_py(py, v)?)?;
            }
            dict.into_any().unbind()
        }
    })
}

fn decode_special(py: Python<'_>, marker: &Value, inner: &Value) -> PyResult<Py<PyAny>> {
    // Like kombu's object_hook, the value is decoded first (bottom-up).
    let v = value_to_py(py, inner)?;
    let v = v.bind(py);
    let out = match marker.as_str() {
        Some("datetime") => datetime_type(py)?.call_method1("fromisoformat", (v,))?,
        Some("date") => datetime_type(py)?
            .call_method1("fromisoformat", (v,))?
            .call_method0("date")?,
        Some("time") => time_type(py)?.call_method1("fromisoformat", (v,))?,
        Some("decimal") => decimal_type(py)?.call1((v,))?,
        Some("uuid") => match v.cast::<PyDict>() {
            Ok(kwargs) => uuid_type(py)?.call((), Some(kwargs))?,
            Err(_) => uuid_type(py)?.call1((v,))?,
        },
        Some("bytes") => v.call_method1("encode", ("utf-8",))?,
        Some("base64") => {
            let s: String = v.extract()?;
            let raw = BASE64
                .decode(s.as_bytes())
                .map_err(|e| PyValueError::new_err(format!("Invalid base64 value: {e}")))?;
            PyBytes::new(py, &raw).into_any()
        }
        _ => {
            return Err(PyValueError::new_err(format!(
                "Unsupported type {marker} in kombu JSON"
            )));
        }
    };
    Ok(out.unbind())
}

/// `burmese._native.loads(data: bytes) -> object`
#[pyfunction]
pub fn loads(py: Python<'_>, data: &[u8]) -> PyResult<Py<PyAny>> {
    let value: Value = serde_json::from_slice(data)
        .map_err(|e| PyValueError::new_err(format!("Invalid JSON: {e}")))?;
    value_to_py(py, &value)
}

/// `burmese._native.dumps(obj) -> bytes`
#[pyfunction]
pub fn dumps<'py>(obj: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyBytes>> {
    let value = py_to_value(obj)?;
    let raw = serde_json::to_vec(&value).map_err(|e| EncodeError::new_err(e.to_string()))?;
    Ok(PyBytes::new(obj.py(), &raw))
}
