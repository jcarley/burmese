//! `_native.Dashboard(config)`: task, queue and worker views for the Django admin.
//!
//! Reads the queues through [`QueueReader`] (it can never take a message), the
//! task records through [`TaskStateStore`], the workers through
//! [`WorkerRegistry`] and Celery's results through [`ResultBackend`]. It writes
//! the Queued record of each message it shows (so a task later run by a Celery
//! worker can still be found), and on request retries a failed task (through
//! [`Publisher`]) or deletes a record.
use crate::convert::value_to_py;
use crate::worker::redis_settings;
use burmese_core::protocol::TaskMessage;
use burmese_core::result::ResultMeta;
use burmese_core::state::{TaskBucket, TaskState};
use burmese_core::traits::{
    Publisher, QueueReader, ResultBackend, TaskEvent, TaskEventKind, TaskRecord, TaskStateStore,
    WorkerInfo, WorkerRegistry, retry_failed, truncated_json,
};
use burmese_redis::{RedisPublisher, RedisQueueReader, RedisResultBackend, RedisStateStore};
use burmese_worker::WorkerConfig;
use chrono::{DateTime, SecondsFormat, Utc};
use futures_util::future::join_all;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyDict;
use serde_json::{Value, json};
use std::fmt::Display;

#[pyclass(frozen)]
pub struct Dashboard {
    /// `None` only while dropping.
    rt: Option<tokio::runtime::Runtime>,
    queues: Vec<String>,
    reader: RedisQueueReader,
    store: RedisStateStore,
    publisher: RedisPublisher,
    backend: Option<RedisResultBackend>,
}

fn runtime_err(e: impl Display) -> PyErr {
    PyRuntimeError::new_err(e.to_string())
}

fn time(t: Option<DateTime<Utc>>) -> Value {
    t.map_or(Value::Null, |t| {
        json!(t.to_rfc3339_opts(SecondsFormat::Micros, false))
    })
}

/// The dashboard's view of the message: a PENDING record, as a Queued event
/// would create it.
fn queued_record(msg: &TaskMessage, queue: &str) -> TaskRecord {
    let e = TaskEvent::from_message(msg, queue, TaskEventKind::Queued);
    TaskRecord {
        task_id: e.task_id,
        state: TaskState::Pending,
        name: e.name,
        queue: e.queue,
        worker: None,
        args_repr: e.args_repr,
        kwargs_repr: e.kwargs_repr,
        retries: msg.retries,
        eta: msg.eta,
        received_at: None,
        started_at: None,
        finished_at: None,
        result_repr: None,
        exception: None,
        traceback: None,
        has_envelope: false,
    }
}

/// One row: the record, with `meta` (a Celery worker's result for a task
/// Burmese only saw queued) filling in what the record can't know.
fn row(r: &TaskRecord, queued: bool, meta: Option<&ResultMeta>) -> Value {
    let exception = r
        .exception
        .as_ref()
        .map(|e| (e.exc_type.clone(), Value::Array(e.exc_message.clone())));
    let mut v = json!({
        "task_id": r.task_id,
        "state": r.state.as_str(),
        "bucket": r.bucket().as_str(),
        "queued": queued,
        "celery_worker": false,
        "name": r.name,
        "queue": r.queue,
        "worker": r.worker,
        "args_repr": r.args_repr,
        "kwargs_repr": r.kwargs_repr,
        "retries": r.retries,
        "eta": time(r.eta),
        "received_at": time(r.received_at),
        "started_at": time(r.started_at),
        "finished_at": time(r.finished_at),
        "result_repr": r.result_repr,
        "exception": exception.as_ref().map(|(t, m)| format!("{t}: {}", messages(m))),
        "traceback": r.traceback,
        "retryable": r.state == TaskState::Failure && r.has_envelope,
        "worker_gone": false,
    });
    if let Some(m) = meta {
        v["celery_worker"] = json!(true);
        v["state"] = json!(m.status.as_str());
        v["finished_at"] = time(m.date_done);
        v["traceback"] = json!(m.traceback);
        if m.status == TaskState::Failure {
            let t = m.result["exc_type"].as_str().unwrap_or("Exception");
            v["exception"] = json!(format!("{t}: {}", messages(&m.result["exc_message"])));
        } else {
            v["result_repr"] = json!(truncated_json(&m.result));
        }
    }
    v
}

fn worker_row(w: &WorkerInfo) -> Value {
    json!({
        "hostname": w.hostname,
        "pid": w.pid,
        "concurrency": w.concurrency,
        "processes": w.processes,
        "threads": w.threads,
        "queues": w.queues,
        "started_at": time(Some(w.started_at)),
        "last_seen": time(Some(w.last_seen)),
    })
}

/// `exc_message` as Python shows a one-argument exception: the bare string.
fn messages(m: &Value) -> String {
    match m.as_array().map(Vec::as_slice) {
        Some([Value::String(s)]) => s.clone(),
        Some([one]) => one.to_string(),
        _ => m.to_string(),
    }
}

impl Dashboard {
    /// A Celery worker's result for `r`, if Burmese only saw it queued.
    async fn celery_result(&self, r: &TaskRecord) -> Option<ResultMeta> {
        if r.state != TaskState::Pending {
            return None;
        }
        let backend = self.backend.as_ref()?;
        let meta = backend.get(&r.task_id).await.ok().flatten()?;
        // A retried failure is PENDING with its old finish time: the result
        // from that failed run is stale, a later one (a Celery worker ran the
        // retry) is not.
        match (meta.date_done, r.finished_at) {
            (Some(done), Some(finished)) if done <= finished => None,
            _ => Some(meta),
        }
    }

    /// The rows of `records`; their result lookups run together (one round
    /// trip on the multiplexed connection, not one per row). Running rows
    /// whose worker is no longer registered are flagged `worker_gone`.
    async fn rows(&self, records: &[TaskRecord]) -> Vec<Value> {
        let running = |r: &TaskRecord| {
            r.worker.is_some() && matches!(r.state, TaskState::Received | TaskState::Started)
        };
        let live: Option<Vec<String>> = if records.iter().any(running) {
            match self.store.workers().await {
                Ok(ws) => Some(ws.into_iter().map(|w| w.hostname).collect()),
                Err(e) => {
                    tracing::warn!("listing workers failed: {e}");
                    None
                }
            }
        } else {
            None
        };
        let metas = join_all(records.iter().map(|r| self.celery_result(r))).await;
        records
            .iter()
            .zip(&metas)
            .map(|(r, m)| {
                let mut v = row(r, false, m.as_ref());
                if let (Some(live), Some(w)) = (&live, &r.worker)
                    && running(r)
                {
                    v["worker_gone"] = json!(!live.contains(w));
                }
                v
            })
            .collect()
    }

    async fn queues_async(&self) -> Result<Value, String> {
        let workers = self.store.workers().await.map_err(|e| e.to_string())?;
        let mut names = self.queues.clone();
        let mut extra: Vec<&String> = workers
            .iter()
            .flat_map(|w| &w.queues)
            .filter(|q| !names.contains(q))
            .collect();
        extra.sort();
        extra.dedup();
        names.extend(extra.into_iter().cloned());
        let lengths = self
            .reader
            .lengths(&names)
            .await
            .map_err(|e| e.to_string())?;
        let rows: Vec<Value> = names
            .iter()
            .zip(lengths)
            .map(|(q, n)| {
                let consumers = workers.iter().filter(|w| w.queues.contains(q)).count();
                json!({ "name": q, "length": n, "workers": consumers })
            })
            .collect();
        Ok(Value::Array(rows))
    }

    async fn tasks_async(
        &self,
        filter: &str,
        offset: usize,
        limit: usize,
    ) -> Result<Value, String> {
        let (total, rows) = match filter {
            "queued" => {
                let (total, page) = self
                    .reader
                    .peek(&self.queues, offset, limit)
                    .await
                    .map_err(|e| e.to_string())?;
                // Recorded together, as in `rows`.
                join_all(page.iter().map(|m| async move {
                    let ev = TaskEvent {
                        eta: m.message.eta,
                        ..TaskEvent::from_message(&m.message, &m.queue, TaskEventKind::Queued)
                    };
                    if let Err(e) = self.store.record(&ev).await {
                        tracing::warn!("recording queued task {} failed: {e}", ev.task_id);
                    }
                }))
                .await;
                let rows = page
                    .iter()
                    .map(|m| row(&queued_record(&m.message, &m.queue), true, None))
                    .collect();
                (total, rows)
            }
            _ => {
                let bucket = bucket_of(filter)?;
                let (total, records) = self
                    .store
                    .list(bucket, offset, limit)
                    .await
                    .map_err(|e| e.to_string())?;
                (total, self.rows(&records).await)
            }
        };
        Ok(json!({ "total": total, "tasks": rows }))
    }

    async fn task_async(&self, task_id: &str) -> Result<Value, String> {
        match self.store.get(task_id).await.map_err(|e| e.to_string())? {
            Some(r) => Ok(self.rows(std::slice::from_ref(&r)).await.remove(0)),
            None => Ok(Value::Null),
        }
    }

    fn block_on<T>(&self, py: Python<'_>, f: impl Future<Output = T> + Send) -> T
    where
        T: Send,
    {
        let rt = self.rt.as_ref().expect("runtime lives until drop");
        py.detach(|| rt.block_on(f))
    }
}

/// The store bucket of a filter name; `None` for "all".
fn bucket_of(filter: &str) -> Result<Option<TaskBucket>, String> {
    Ok(Some(match filter {
        "all" => return Ok(None),
        "scheduled" => TaskBucket::Scheduled,
        "running" => TaskBucket::Running,
        "succeeded" => TaskBucket::Success,
        "failed" => TaskBucket::Failure,
        "retried" => TaskBucket::Retry,
        "revoked" => TaskBucket::Revoked,
        other => return Err(format!("unknown filter {other:?}")),
    }))
}

#[pymethods]
impl Dashboard {
    /// Connects to the broker's Redis (and the result backend's, if set) with
    /// `config`, the dict `burmese.cli.redis_config` builds.
    #[new]
    fn new(py: Python<'_>, config: &Bound<'_, PyDict>) -> PyResult<Self> {
        let mut cfg = WorkerConfig::new("dashboard", "");
        redis_settings(&mut cfg, config)?;
        // Small and multi-threaded: the connection managers spawn tasks that
        // must keep running between calls.
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .map_err(runtime_err)?;
        let backend_cfg = cfg.result_backend_config();
        let redis = cfg.redis.clone();
        let (reader, store, publisher, backend) = py
            .detach(|| {
                rt.block_on(async {
                    let reader = RedisQueueReader::connect(redis.clone())
                        .await
                        .map_err(|e| e.to_string())?;
                    let store = RedisStateStore::connect(redis.clone())
                        .await
                        .map_err(|e| e.to_string())?;
                    let publisher = RedisPublisher::connect(redis)
                        .await
                        .map_err(|e| e.to_string())?;
                    let backend = match backend_cfg {
                        Some(c) => Some(
                            RedisResultBackend::connect(c)
                                .await
                                .map_err(|e| e.to_string())?,
                        ),
                        None => None,
                    };
                    Ok::<_, String>((reader, store, publisher, backend))
                })
            })
            .map_err(runtime_err)?;
        Ok(Self {
            rt: Some(rt),
            queues: cfg.queues,
            reader,
            store,
            publisher,
            backend,
        })
    }

    /// `{"total": n, "tasks": [row, ...]}` for `filter` (all, queued,
    /// scheduled, running, succeeded, failed, retried, revoked), newest first.
    fn tasks(
        &self,
        py: Python<'_>,
        filter: &str,
        offset: usize,
        limit: usize,
    ) -> PyResult<Py<PyAny>> {
        if filter != "queued" {
            bucket_of(filter).map_err(PyValueError::new_err)?;
        }
        let v = self
            .block_on(py, self.tasks_async(filter, offset, limit))
            .map_err(runtime_err)?;
        value_to_py(py, &v)
    }

    /// The row of `task_id`, or `None` when there is no record of it.
    fn task(&self, py: Python<'_>, task_id: &str) -> PyResult<Py<PyAny>> {
        let v = self
            .block_on(py, self.task_async(task_id))
            .map_err(runtime_err)?;
        value_to_py(py, &v)
    }

    /// `[{"name", "length", "workers"}, ...]`: the configured queues, then any
    /// other queue a live worker consumes; `length` counts every priority.
    fn queues(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let v = self
            .block_on(py, self.queues_async())
            .map_err(runtime_err)?;
        value_to_py(py, &v)
    }

    /// The live workers, by hostname, as their heartbeats describe them.
    fn workers(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let ws = self
            .block_on(py, self.store.workers())
            .map_err(runtime_err)?;
        value_to_py(py, &Value::Array(ws.iter().map(worker_row).collect()))
    }

    /// Publish a failed task's message again; false if it isn't retryable
    /// (not failed, no stored message, or already retried).
    fn retry(&self, py: Python<'_>, task_id: &str) -> PyResult<bool> {
        let publisher: &dyn Publisher = &self.publisher;
        self.block_on(py, retry_failed(&self.store, publisher, task_id))
            .map_err(runtime_err)
    }

    /// Remove the task's record (never its Celery result); false if there was none.
    fn delete(&self, py: Python<'_>, task_id: &str) -> PyResult<bool> {
        self.block_on(py, self.store.delete(task_id))
            .map_err(runtime_err)
    }
}

impl Drop for Dashboard {
    fn drop(&mut self) {
        // Never wait for the runtime's threads: after a fork they don't exist.
        if let Some(rt) = self.rt.take() {
            rt.shutdown_background();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exception_messages_read_like_python() {
        assert_eq!(messages(&json!(["kaboom"])), "kaboom");
        assert_eq!(messages(&json!([3])), "3");
        assert_eq!(messages(&json!(["a", 1])), r#"["a",1]"#);
    }
}
