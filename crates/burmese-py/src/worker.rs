//! `_native.run_worker(config)`: runs the Rust worker supervisor.
use burmese_worker::sizing::{cpu_count, resolve_sizing, system_cpu_limit};
use burmese_worker::{StartMethod, WorkerConfig};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyDict;
use std::io::IsTerminal;
use std::time::Duration;
use tracing_subscriber::EnvFilter;

/// `config[key]`, or `None` when it's missing or `None`.
fn opt<'py, T: FromPyObjectOwned<'py>>(
    config: &Bound<'py, PyDict>,
    key: &str,
) -> PyResult<Option<T>> {
    match config.get_item(key)? {
        Some(v) if !v.is_none() => v.extract::<T>().map(Some).map_err(|e| {
            let e: PyErr = e.into();
            PyValueError::new_err(format!("config[{key:?}]: {e}"))
        }),
        _ => Ok(None),
    }
}

fn req<'py, T: FromPyObjectOwned<'py>>(config: &Bound<'py, PyDict>, key: &str) -> PyResult<T> {
    opt(config, key)?.ok_or_else(|| PyValueError::new_err(format!("config[{key:?}] is required")))
}

/// Seconds as a `Duration`; `None` (and 0, as Celery treats it) mean "not set".
fn secs(v: Option<f64>) -> Option<Duration> {
    v.filter(|s| s.is_finite() && *s > 0.0)
        .map(Duration::from_secs_f64)
}

/// Celery log level names to a tracing filter directive.
fn tracing_level(level: &str) -> &'static str {
    match level.to_ascii_lowercase().as_str() {
        "trace" => "trace",
        "debug" => "debug",
        "warn" | "warning" => "warn",
        "error" | "critical" | "fatal" => "error",
        _ => "info",
    }
}

/// Sets `cfg`'s queues, broker and result backend from `config` (the keys of
/// `burmese.cli.redis_config`), shared by the worker and the dashboard so both
/// use the same Redis keys and record TTL.
pub(crate) fn redis_settings(cfg: &mut WorkerConfig, config: &Bound<'_, PyDict>) -> PyResult<()> {
    if let Some(queues) = opt::<Vec<String>>(config, "queues")?
        && !queues.is_empty()
    {
        cfg.queues = queues;
    }
    cfg.redis.url = req(config, "broker_url")?;
    cfg.result_backend_url = opt(config, "result_backend")?;
    if let Some(vt) = secs(opt(config, "visibility_timeout")?) {
        cfg.redis.visibility_timeout = vt;
    }
    if let Some(steps) = opt::<Vec<u8>>(config, "priority_steps")? {
        if steps.is_empty() {
            return Err(PyValueError::new_err("priority_steps must not be empty"));
        }
        cfg.redis.priority_steps = steps;
    }
    if let Some(sep) = opt::<String>(config, "sep")? {
        cfg.redis.sep = sep;
    }
    if let Some(t) = secs(opt(config, "socket_timeout")?) {
        cfg.redis.socket_timeout = Some(t);
    }
    if let Some(t) = secs(opt(config, "socket_connect_timeout")?) {
        cfg.redis.socket_connect_timeout = Some(t);
    }
    if let Some(t) = secs(opt(config, "result_socket_timeout")?) {
        cfg.result_socket_timeout = Some(t);
    }
    if let Some(t) = secs(opt(config, "result_socket_connect_timeout")?) {
        cfg.result_socket_connect_timeout = Some(t);
    }
    if config.contains("result_expires")? {
        // Present but None/0: results are stored without a TTL, as in Celery.
        cfg.redis.result_expires = secs(opt(config, "result_expires")?);
    }
    if let Some(ttl) = cfg.redis.result_expires {
        cfg.redis.record_expires = ttl;
    }
    Ok(())
}

/// Builds the worker config from the dict `burmese.cli` passes.
fn worker_config(config: &Bound<'_, PyDict>) -> PyResult<WorkerConfig> {
    let mut cfg = WorkerConfig::new(
        req::<String>(config, "app")?,
        req::<String>(config, "python")?,
    );
    if let Some(cwd) = opt::<String>(config, "cwd")? {
        cfg.cwd = cwd.into();
    }
    cfg.sizing = resolve_sizing(
        opt(config, "concurrency")?,
        opt(config, "processes")?,
        opt(config, "threads")?,
        system_cpu_limit(),
        cpu_count(),
    );
    cfg.start_method = match opt::<String>(config, "start_method")?.as_deref() {
        None | Some("fork") => StartMethod::Fork,
        Some("spawn") => StartMethod::Spawn,
        Some(other) => {
            return Err(PyValueError::new_err(format!(
                "start_method must be 'fork' or 'spawn', not {other:?}"
            )));
        }
    };
    if let Some(hostname) = opt::<String>(config, "hostname")? {
        cfg.hostname = hostname;
    }
    redis_settings(&mut cfg, config)?;
    cfg.max_memory_per_child_kib = opt::<u64>(config, "max_memory_per_child")?.filter(|&k| k > 0);
    cfg.max_tasks_per_child = opt::<u64>(config, "max_tasks_per_child")?.filter(|&n| n > 0);
    if let Some(retry) = opt::<bool>(config, "connection_retry_on_startup")? {
        cfg.connection_retry_on_startup = retry;
    }
    if config.contains("connection_max_retries")? {
        // Celery: 0 or None retries forever.
        cfg.connection_max_retries =
            opt::<u32>(config, "connection_max_retries")?.filter(|&n| n > 0);
    }
    if let Some(t) = opt::<f64>(config, "shutdown_timeout")? {
        cfg.shutdown_timeout = secs(Some(t));
    }
    Ok(cfg)
}

/// `level` (or `RUST_LOG`), with the banner and readiness lines always on, and
/// forwarded child output too: at `-l error` a task's stderr (tracebacks
/// included) must still show. Children filter their own logging by `level`.
fn filter_for(level: &str, env: Option<EnvFilter>) -> EnvFilter {
    let always_on = |d: String| d.parse().expect("valid directive");
    env.unwrap_or_else(|| EnvFilter::new(level))
        .add_directive(always_on(format!(
            "{}=info",
            burmese_worker::run::BANNER_TARGET
        )))
        .add_directive(always_on(format!(
            "{}=warn",
            burmese_worker::pool::CHILD_TARGET
        )))
}

/// Logs to stderr at `level` (a Celery level name); `RUST_LOG` overrides it.
fn init_logging(level: &str) {
    let filter = filter_for(level, EnvFilter::try_from_default_env().ok());
    // A second worker in the same process keeps the first subscriber.
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .with_target(false)
        .try_init();
}

/// Runs a worker until SIGINT/SIGTERM. The GIL is released meanwhile.
///
/// Raises `RuntimeError` if the worker can't start, or after a cold shutdown.
#[pyfunction]
pub fn run_worker(py: Python<'_>, config: &Bound<'_, PyDict>) -> PyResult<()> {
    let cfg = worker_config(config)?;
    let level = opt::<String>(config, "log_level")?.unwrap_or_else(|| "warning".into());
    let mut cfg = cfg;
    cfg.log_level = level.clone();
    let level = tracing_level(&level);
    py.detach(move || {
        init_logging(level);
        burmese_worker::run(cfg)
    })
    .map_err(|e| PyRuntimeError::new_err(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn levels() {
        assert_eq!(tracing_level("INFO"), "info");
        assert_eq!(tracing_level("WARNING"), "warn");
        assert_eq!(tracing_level("critical"), "error");
        assert_eq!(tracing_level("debug"), "debug");
        assert_eq!(tracing_level("bogus"), "info");
    }

    #[test]
    fn banner_always_enabled() {
        let f = filter_for("warn", None).to_string();
        assert!(f.contains("burmese::banner=info"), "{f}");
        let f = filter_for("error", None).to_string();
        assert!(f.contains("burmese::child=warn"), "{f}");
        assert!(f.contains("warn"), "{f}");
    }

    #[test]
    fn seconds() {
        assert_eq!(secs(None), None);
        assert_eq!(secs(Some(0.0)), None);
        assert_eq!(secs(Some(1.5)), Some(Duration::from_millis(1500)));
    }
}
