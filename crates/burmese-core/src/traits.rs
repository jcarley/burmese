//! Abstraction layer over brokers, result backends and the task-state store.
use crate::protocol::{Envelope, TaskMessage};
use crate::result::{ExceptionInfo, ResultMeta};
use crate::state::TaskState;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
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
    /// Push back now (warm shutdown) with redelivered=true.
    async fn restore(&self, tag: &DeliveryTag) -> Result<(), BrokerError>;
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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskEventKind {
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
    pub result_repr: Option<String>,
    pub exception: Option<ExceptionInfo>,
    pub traceback: Option<String>,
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
    pub received_at: Option<DateTime<Utc>>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub result_repr: Option<String>,
    pub exception: Option<ExceptionInfo>,
    pub traceback: Option<String>,
}

#[async_trait]
pub trait TaskStateStore: Send + Sync {
    /// Merge the event into the task's record.
    async fn record(&self, event: &TaskEvent) -> Result<(), StoreError>;
    async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, StoreError>;
}
