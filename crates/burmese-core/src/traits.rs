//! Abstraction layer over brokers, result backends and the task-state store.
use crate::protocol::{Envelope, TaskMessage};
use crate::result::{ExceptionInfo, ResultMeta};
use crate::state::{TaskBucket, TaskState};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DeliveryTag(pub String);

#[derive(Debug, Clone)]
pub struct Delivery {
    pub tag: DeliveryTag,
    pub queue: String,
    pub envelope: Envelope,
    pub message: TaskMessage,
}

#[derive(Debug, thiserror::Error)]
pub enum BrokerError {
    #[error("broker error: {0}")]
    Message(String),
}

#[derive(Debug, thiserror::Error)]
pub enum BackendError {
    #[error("backend error: {0}")]
    Message(String),
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("state store error: {0}")]
    Message(String),
}

#[async_trait]
pub trait Broker: Send + Sync {
    /// Receive one message from `queues`, recording it as unacked.
    async fn receive(
        &self,
        queues: &[String],
        timeout: Duration,
    ) -> Result<Option<Delivery>, BrokerError>;
    async fn ack(&self, tag: &DeliveryTag) -> Result<(), BrokerError>;
    /// Push back now (warm shutdown) with redelivered=true, to be received next.
    async fn restore(&self, tag: &DeliveryTag) -> Result<(), BrokerError>;
    /// kombu's `reject(requeue=True)`: push back with redelivered=true to the
    /// back of its queue (received after what is already waiting). A tag that
    /// is no longer unacked is a no-op.
    async fn requeue(&self, tag: &DeliveryTag) -> Result<(), BrokerError>;
    /// [`Broker::restore`] each of `tags` (warm shutdown's ETA-held messages),
    /// one result per tag, in order. Implementations should reuse one
    /// connection and give up on a tag after `per_tag`; this default restores
    /// one by one without that bound (callers bound the whole call).
    async fn restore_many(
        &self,
        tags: &[DeliveryTag],
        per_tag: Duration,
    ) -> Vec<Result<(), BrokerError>> {
        let _ = per_tag;
        let mut out = Vec::with_capacity(tags.len());
        for tag in tags {
            out.push(self.restore(tag).await);
        }
        out
    }
    /// Visibility-timeout sweep; returns number restored.
    async fn restore_visible(&self) -> Result<usize, BrokerError>;
}

/// The producer side of the broker.
#[async_trait]
pub trait Publisher: Send + Sync {
    /// Publish `payload` (a whole envelope: body, headers, properties) onto
    /// `queue`, as a Celery producer does, honouring `properties.priority`.
    async fn publish(&self, queue: &str, payload: &Value) -> Result<(), BrokerError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreOutcome {
    Stored,
    SkippedAlreadySucceeded,
}

#[async_trait]
pub trait ResultBackend: Send + Sync {
    /// Store a result (never overwriting SUCCESS) and notify waiters.
    async fn store(&self, meta: &ResultMeta) -> Result<StoreOutcome, BackendError>;
    async fn get(&self, task_id: &str) -> Result<Option<ResultMeta>, BackendError>;
    /// Waits until `task_id`'s stored state is ready (`TaskState::is_ready`), as
    /// a Celery client's `.get()` does by subscribing. `None` on timeout;
    /// `timeout: None` waits forever.
    async fn wait(
        &self,
        task_id: &str,
        timeout: Option<std::time::Duration>,
    ) -> Result<Option<ResultMeta>, BackendError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskEventKind {
    /// Seen waiting in a queue (by the dashboard): creates a PENDING record if
    /// there is none, and never changes an existing one.
    Queued,
    Received,
    Started,
    Succeeded,
    Failed,
    Retried,
    Revoked,
}

#[derive(Debug, Clone)]
pub struct TaskEvent {
    pub task_id: String,
    pub kind: TaskEventKind,
    pub at: DateTime<Utc>,
    pub name: Option<String>,
    pub queue: Option<String>,
    pub worker: Option<String>,
    pub args_repr: Option<String>,
    pub kwargs_repr: Option<String>,
    pub retries: Option<u32>,
    /// Queued: the message's ETA. Received: the ETA it is held until, or
    /// `None` (it runs now), which clears the record's.
    pub eta: Option<DateTime<Utc>>,
    pub result_repr: Option<String>,
    pub exception: Option<ExceptionInfo>,
    pub traceback: Option<String>,
    /// Failed: the message as received, kept so the dashboard can retry it.
    pub envelope: Option<Value>,
}

/// Longest args, kwargs and result repr stored in a task record.
pub const REPR_MAX_CHARS: usize = 200;

/// `v` as JSON, cut to [`REPR_MAX_CHARS`] characters.
pub fn truncated_json(v: &Value) -> String {
    v.to_string().chars().take(REPR_MAX_CHARS).collect()
}

impl TaskEvent {
    /// A `kind` event for `id` now, with no details.
    pub fn new(id: &str, kind: TaskEventKind) -> Self {
        Self {
            task_id: id.into(),
            kind,
            at: Utc::now(),
            name: None,
            queue: None,
            worker: None,
            args_repr: None,
            kwargs_repr: None,
            retries: None,
            eta: None,
            result_repr: None,
            exception: None,
            traceback: None,
            envelope: None,
        }
    }

    /// A `kind` event with what `msg` (from `queue`) says about the task: name,
    /// queue, args/kwargs reprs (the message's own, else JSON cut to 200 chars)
    /// and retries. `eta` is left unset.
    pub fn from_message(msg: &TaskMessage, queue: &str, kind: TaskEventKind) -> Self {
        Self {
            name: Some(msg.task.clone()),
            queue: Some(queue.into()),
            args_repr: Some(
                msg.argsrepr
                    .clone()
                    .unwrap_or_else(|| truncated_json(&Value::Array(msg.args.clone()))),
            ),
            kwargs_repr: Some(
                msg.kwargsrepr
                    .clone()
                    .unwrap_or_else(|| truncated_json(&Value::Object(msg.kwargs.clone()))),
            ),
            retries: Some(msg.retries),
            ..Self::new(&msg.id, kind)
        }
    }
}

#[derive(Debug, Clone)]
pub struct TaskRecord {
    pub task_id: String,
    pub state: TaskState,
    pub name: Option<String>,
    pub queue: Option<String>,
    pub worker: Option<String>,
    pub args_repr: Option<String>,
    pub kwargs_repr: Option<String>,
    pub retries: u32,
    pub eta: Option<DateTime<Utc>>,
    pub received_at: Option<DateTime<Utc>>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub result_repr: Option<String>,
    pub exception: Option<ExceptionInfo>,
    pub traceback: Option<String>,
    /// The failed message is stored, so [`TaskStateStore::claim_retry`] can take it.
    pub has_envelope: bool,
}

impl TaskRecord {
    pub fn bucket(&self) -> TaskBucket {
        TaskBucket::of(self.state, self.eta.is_some(), self.retries)
    }
}

#[async_trait]
pub trait TaskStateStore: Send + Sync {
    /// Merge the event into the task's record.
    async fn record(&self, event: &TaskEvent) -> Result<(), StoreError>;
    async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, StoreError>;
    /// The records in `bucket` (all of them for `None`), last updated first:
    /// the total and the page `offset..offset + limit`.
    async fn list(
        &self,
        bucket: Option<TaskBucket>,
        offset: usize,
        limit: usize,
    ) -> Result<(usize, Vec<TaskRecord>), StoreError>;
    /// Atomically move a FAILURE record that has a stored envelope to PENDING
    /// and hand back what to publish; `None` for any other record, so of two
    /// concurrent claims only one wins. Keeps the failure details for
    /// [`TaskStateStore::unclaim_retry`].
    async fn claim_retry(&self, task_id: &str) -> Result<Option<RetryClaim>, StoreError>;
    /// Undo a claim whose publish failed: back to FAILURE.
    async fn unclaim_retry(&self, task_id: &str) -> Result<(), StoreError>;
    /// Remove the record; false if there was none.
    async fn delete(&self, task_id: &str) -> Result<bool, StoreError>;
}

/// A failed task claimed for retry: its queue and the envelope it failed with.
#[derive(Debug, Clone)]
pub struct RetryClaim {
    pub queue: String,
    pub envelope: Value,
}

/// Publish a failed task's message again (the dashboard's retry). Claim first,
/// then publish: a crash in between leaves a PENDING record and no message,
/// never two messages. False if the record was not retryable.
pub async fn retry_failed(
    store: &dyn TaskStateStore,
    publisher: &dyn Publisher,
    task_id: &str,
) -> Result<bool, StoreError> {
    let Some(claim) = store.claim_retry(task_id).await? else {
        return Ok(false);
    };
    let payload = crate::protocol::retry_payload(&claim.envelope);
    if let Err(e) = publisher.publish(&claim.queue, &payload).await {
        store.unclaim_retry(task_id).await?;
        return Err(StoreError::Message(e.to_string()));
    }
    Ok(true)
}

/// A live worker, as its heartbeat last described it.
#[derive(Debug, Clone, PartialEq)]
pub struct WorkerInfo {
    pub hostname: String,
    pub pid: u32,
    pub concurrency: usize,
    pub processes: usize,
    pub threads: usize,
    pub queues: Vec<String>,
    pub started_at: DateTime<Utc>,
    pub last_seen: DateTime<Utc>,
}

/// Workers announce themselves here; a worker whose heartbeat is older than
/// its `ttl` is gone.
#[async_trait]
pub trait WorkerRegistry: Send + Sync {
    async fn heartbeat(&self, worker: &WorkerInfo, ttl: Duration) -> Result<(), StoreError>;
    async fn deregister(&self, hostname: &str) -> Result<(), StoreError>;
    /// The live workers, by hostname.
    async fn workers(&self) -> Result<Vec<WorkerInfo>, StoreError>;
}

/// A message waiting in a queue.
#[derive(Debug, Clone)]
pub struct QueuedMessage {
    pub queue: String,
    pub message: TaskMessage,
}

/// Read-only access to the waiting messages, for the dashboard: it can look
/// at queues but never take a message off one.
#[async_trait]
pub trait QueueReader: Send + Sync {
    /// The messages waiting in `queues`, in priority order and newest first
    /// within a priority: the total and the page `offset..offset + limit`.
    /// Undecodable messages count in the total but are left out of the page.
    async fn peek(
        &self,
        queues: &[String],
        offset: usize,
        limit: usize,
    ) -> Result<(usize, Vec<QueuedMessage>), BrokerError>;
    /// The number of messages waiting in each of `queues`, every priority included.
    async fn lengths(&self, queues: &[String]) -> Result<Vec<usize>, BrokerError>;
}
