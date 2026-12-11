//! `_native.Client(config)`: what a Burmese app's producer side needs. It
//! publishes task messages (built as a Celery 5.7 producer builds them) and
//! reads or waits on results, all through the core traits.
use crate::convert::{py_to_value, value_to_py};
use crate::worker::redis_settings;
use burmese_core::protocol::{OutgoingTask, build_message};
use burmese_core::result::ResultMeta;
use burmese_core::traits::{Publisher, ResultBackend};
use burmese_redis::{RedisPublisher, RedisResultBackend};
use burmese_worker::WorkerConfig;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyDict;
use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;

/// How often a wait returns to Python to check for signals (Ctrl-C).
const SIGNAL_CHECK: Duration = Duration::from_millis(100);

#[pyclass(frozen)]
pub struct Client {
    /// `None` only while dropping.
    rt: Option<tokio::runtime::Runtime>,
    publisher: RedisPublisher,
    backend: Option<Arc<RedisResultBackend>>,
}

fn runtime_err(e: impl Display) -> PyErr {
    PyRuntimeError::new_err(e.to_string())
}

impl Client {
    fn rt(&self) -> &tokio::runtime::Runtime {
        self.rt.as_ref().expect("runtime lives until drop")
    }

    fn backend(&self) -> PyResult<&Arc<RedisResultBackend>> {
        self.backend
            .as_ref()
            .ok_or_else(|| PyRuntimeError::new_err("no result backend configured"))
    }
}

#[pymethods]
impl Client {
    /// Connects with `config`, the dict `burmese.cli.redis_config` builds.
    #[new]
    fn new(py: Python<'_>, config: &Bound<'_, PyDict>) -> PyResult<Self> {
        let mut cfg = WorkerConfig::new("client", "");
        redis_settings(&mut cfg, config)?;
        // Multi-threaded: the connection managers spawn tasks that must keep
        // running between calls.
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .map_err(runtime_err)?;
        let backend_cfg = cfg.result_backend_config();
        let redis = cfg.redis.clone();
        let (publisher, backend) = py
            .detach(|| {
                rt.block_on(async {
                    let publisher = RedisPublisher::connect(redis)
                        .await
                        .map_err(|e| e.to_string())?;
                    let backend = match backend_cfg {
                        Some(c) => Some(Arc::new(
                            RedisResultBackend::connect(c)
                                .await
                                .map_err(|e| e.to_string())?,
                        )),
                        None => None,
                    };
                    Ok::<_, String>((publisher, backend))
                })
            })
            .map_err(runtime_err)?;
        Ok(Self {
            rt: Some(rt),
            publisher,
            backend,
        })
    }

    /// Publishes a task: `task` holds the `OutgoingTask` fields.
    fn send(&self, py: Python<'_>, task: &Bound<'_, PyAny>) -> PyResult<()> {
        let task: OutgoingTask = serde_json::from_value(py_to_value(task)?)
            .map_err(|e| PyValueError::new_err(format!("invalid task: {e}")))?;
        let message = build_message(&task);
        py.detach(|| {
            self.rt()
                .block_on(self.publisher.publish(&task.queue, &message))
        })
        .map_err(runtime_err)
    }

    /// The stored result meta of `task_id` (Celery's JSON), or `None`.
    fn get(&self, py: Python<'_>, task_id: &str) -> PyResult<Py<PyAny>> {
        let backend = self.backend()?;
        let meta = py
            .detach(|| self.rt().block_on(backend.get(task_id)))
            .map_err(runtime_err)?;
        value_to_py(py, &meta.map(|m| m.to_json()).unwrap_or_default())
    }

    /// Stores `meta` (Celery's result JSON, any state) and publishes it, as
    /// Celery's `backend.store_result` (a stored SUCCESS is never overwritten).
    fn store(&self, py: Python<'_>, meta: &Bound<'_, PyAny>) -> PyResult<()> {
        let backend = self.backend()?;
        let meta = ResultMeta::from_json(&py_to_value(meta)?)
            .map_err(|e| PyValueError::new_err(format!("invalid result meta: {e}")))?;
        py.detach(|| self.rt().block_on(backend.store(&meta)))
            .map(drop)
            .map_err(runtime_err)
    }

    /// Waits until `task_id` is ready; `None` after `timeout` seconds
    /// (`None`: forever). Interruptible: signal handlers (Ctrl-C) run meanwhile.
    #[pyo3(signature = (task_id, timeout=None))]
    fn wait(&self, py: Python<'_>, task_id: &str, timeout: Option<f64>) -> PyResult<Py<PyAny>> {
        let timeout = timeout
            .map(|t| Duration::try_from_secs_f64(t.max(0.0)))
            .transpose()
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        let backend = self.backend()?.clone();
        let id = task_id.to_owned();
        let mut handle = self
            .rt()
            .spawn(async move { backend.wait(&id, timeout).await });
        loop {
            let polled = py.detach(|| {
                self.rt()
                    .block_on(async { tokio::time::timeout(SIGNAL_CHECK, &mut handle).await })
            });
            match polled {
                Ok(joined) => {
                    let meta = joined.map_err(runtime_err)?.map_err(runtime_err)?;
                    return value_to_py(py, &meta.map(|m| m.to_json()).unwrap_or_default());
                }
                Err(_) => {
                    if let Err(e) = py.check_signals() {
                        handle.abort();
                        return Err(e);
                    }
                }
            }
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        // Never wait for the runtime's threads: after a fork they don't exist.
        if let Some(rt) = self.rt.take() {
            rt.shutdown_background();
        }
    }
}
