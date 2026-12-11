//! In-memory fakes of the core traits (feature `testing`).
use crate::protocol::parse_envelope;
use crate::result::ResultMeta;
use crate::state::{TaskBucket, TaskState};
use crate::traits::*;
use async_trait::async_trait;
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::Duration;

#[derive(Default)]
struct BrokerInner {
    queues: HashMap<String, VecDeque<Vec<u8>>>,
    unacked: HashMap<String, (String, Vec<u8>)>,
}

#[derive(Default)]
pub struct MemoryBroker {
    inner: Mutex<BrokerInner>,
}

impl MemoryBroker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&self, queue: &str, payload: &[u8]) {
        self.inner
            .lock()
            .unwrap()
            .queues
            .entry(queue.to_string())
            .or_default()
            .push_back(payload.to_vec());
    }

    pub fn unacked_count(&self) -> usize {
        self.inner.lock().unwrap().unacked.len()
    }

    pub fn queue_len(&self, q: &str) -> usize {
        self.inner
            .lock()
            .unwrap()
            .queues
            .get(q)
            .map_or(0, |d| d.len())
    }

    /// Pop one payload. Outer `None`: nothing queued. Inner `None`: payload was
    /// undecodable and has been dropped.
    /// Back on its queue with `redelivered` set: next to be received (`restore`,
    /// kombu's `RPUSH`) or last (`requeue`, `LPUSH`). Unknown tags are a no-op.
    fn put_back(&self, tag: &DeliveryTag, last: bool) -> Result<(), BrokerError> {
        let mut inner = self.inner.lock().unwrap();
        let Some((queue, payload)) = inner.unacked.remove(&tag.0) else {
            return Ok(());
        };
        let mut v: Value =
            serde_json::from_slice(&payload).map_err(|e| BrokerError::Message(e.to_string()))?;
        v["headers"]["redelivered"] = Value::Bool(true);
        v["properties"]["delivery_info"]["redelivered"] = Value::Bool(true);
        let bytes = serde_json::to_vec(&v).map_err(|e| BrokerError::Message(e.to_string()))?;
        let q = inner.queues.entry(queue).or_default();
        if last {
            q.push_back(bytes);
        } else {
            q.push_front(bytes);
        }
        Ok(())
    }

    fn try_pop(&self, queues: &[String]) -> Option<Option<Delivery>> {
        let mut inner = self.inner.lock().unwrap();
        for q in queues {
            let Some(payload) = inner.queues.get_mut(q).and_then(|d| d.pop_front()) else {
                continue;
            };
            let Ok((envelope, message)) = parse_envelope(&payload) else {
                return Some(None);
            };
            let tag = envelope.raw["properties"]["delivery_tag"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            inner.unacked.insert(tag.clone(), (q.clone(), payload));
            return Some(Some(Delivery {
                tag: DeliveryTag(tag),
                queue: q.clone(),
                envelope,
                message,
            }));
        }
        None
    }
}

#[async_trait]
impl Broker for MemoryBroker {
    async fn receive(
        &self,
        queues: &[String],
        timeout: Duration,
    ) -> Result<Option<Delivery>, BrokerError> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(popped) = self.try_pop(queues) {
                return Ok(popped);
            }
            if tokio::time::Instant::now() >= deadline {
                return Ok(None);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn ack(&self, tag: &DeliveryTag) -> Result<(), BrokerError> {
        self.inner.lock().unwrap().unacked.remove(&tag.0);
        Ok(())
    }

    async fn restore(&self, tag: &DeliveryTag) -> Result<(), BrokerError> {
        self.put_back(tag, false)
    }

    async fn requeue(&self, tag: &DeliveryTag) -> Result<(), BrokerError> {
        self.put_back(tag, true)
    }

    async fn restore_visible(&self) -> Result<usize, BrokerError> {
        Ok(0)
    }
}

#[async_trait]
impl Publisher for MemoryBroker {
    async fn publish(&self, queue: &str, payload: &Value) -> Result<(), BrokerError> {
        let bytes = serde_json::to_vec(payload).map_err(|e| BrokerError::Message(e.to_string()))?;
        self.push(queue, &bytes);
        Ok(())
    }
}

#[derive(Default)]
pub struct MemoryBackend {
    metas: Mutex<HashMap<String, ResultMeta>>,
    stored: tokio::sync::Notify,
}

impl MemoryBackend {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn stored(&self, id: &str) -> Option<ResultMeta> {
        self.metas.lock().unwrap().get(id).cloned()
    }
}

#[async_trait]
impl ResultBackend for MemoryBackend {
    async fn store(&self, meta: &ResultMeta) -> Result<StoreOutcome, BackendError> {
        let mut m = self.metas.lock().unwrap();
        if m.get(&meta.task_id)
            .is_some_and(|x| x.status == TaskState::Success)
        {
            return Ok(StoreOutcome::SkippedAlreadySucceeded);
        }
        m.insert(meta.task_id.clone(), meta.clone());
        drop(m);
        self.stored.notify_waiters();
        Ok(StoreOutcome::Stored)
    }

    async fn get(&self, task_id: &str) -> Result<Option<ResultMeta>, BackendError> {
        Ok(self.stored(task_id))
    }

    async fn wait(
        &self,
        task_id: &str,
        timeout: Option<Duration>,
    ) -> Result<Option<ResultMeta>, BackendError> {
        let ready = async {
            loop {
                // Register before checking, so a store in between isn't missed.
                let notified = self.stored.notified();
                if let Some(m) = self.stored(task_id).filter(|m| m.status.is_ready()) {
                    return m;
                }
                notified.await;
            }
        };
        Ok(match timeout {
            Some(t) => tokio::time::timeout(t, ready).await.ok(),
            None => Some(ready.await),
        })
    }
}

/// Each record with the sequence number of its last update, and the last one.
type Records = (HashMap<String, (u64, TaskRecord)>, u64);

#[derive(Default)]
pub struct MemoryStateStore {
    records: Mutex<Records>,
    /// The stored envelope of each record that has one.
    envelopes: Mutex<HashMap<String, Value>>,
}

impl MemoryStateStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl TaskStateStore for MemoryStateStore {
    async fn record(&self, e: &TaskEvent) -> Result<(), StoreError> {
        let mut guard = self.records.lock().unwrap();
        let (recs, seq) = &mut *guard;
        if e.kind == TaskEventKind::Queued && recs.contains_key(&e.task_id) {
            return Ok(());
        }
        *seq += 1;
        let (at, r) = recs.entry(e.task_id.clone()).or_insert_with(|| {
            (
                0,
                TaskRecord {
                    task_id: e.task_id.clone(),
                    state: TaskState::Pending,
                    name: None,
                    queue: None,
                    worker: None,
                    args_repr: None,
                    kwargs_repr: None,
                    retries: 0,
                    eta: None,
                    received_at: None,
                    started_at: None,
                    finished_at: None,
                    result_repr: None,
                    exception: None,
                    traceback: None,
                    has_envelope: false,
                },
            )
        });
        *at = *seq;
        match e.kind {
            TaskEventKind::Queued => {
                r.name = e.name.clone();
                r.queue = e.queue.clone();
                r.args_repr = e.args_repr.clone();
                r.kwargs_repr = e.kwargs_repr.clone();
                r.retries = e.retries.unwrap_or_default();
                r.eta = e.eta;
            }
            TaskEventKind::Received => {
                r.state = TaskState::Received;
                r.received_at = Some(e.at);
                r.eta = e.eta;
                r.name = e.name.clone().or(r.name.take());
                r.queue = e.queue.clone().or(r.queue.take());
                r.args_repr = e.args_repr.clone().or(r.args_repr.take());
                r.kwargs_repr = e.kwargs_repr.clone().or(r.kwargs_repr.take());
                r.worker = e.worker.clone().or(r.worker.take());
                // Never move retries backwards: history is kept across a retry's re-receive.
                if let Some(n) = e.retries {
                    r.retries = r.retries.max(n);
                }
            }
            TaskEventKind::Started => {
                r.state = TaskState::Started;
                r.started_at = Some(e.at);
                r.worker = e.worker.clone().or(r.worker.take());
            }
            // A late Retried: a newer attempt (retries > n) was already
            // received, maybe even finished (countdown=0). It only counts the
            // retry; the record stays on the newer attempt.
            TaskEventKind::Retried if e.retries.is_some_and(|n| r.retries > n) => {
                let n = e.retries.unwrap_or_default();
                r.retries = r.retries.max(n.saturating_add(1));
            }
            TaskEventKind::Succeeded
            | TaskEventKind::Failed
            | TaskEventKind::Retried
            | TaskEventKind::Revoked => {
                r.state = match e.kind {
                    TaskEventKind::Succeeded => TaskState::Success,
                    TaskEventKind::Failed => TaskState::Failure,
                    TaskEventKind::Retried => TaskState::Retry,
                    _ => TaskState::Revoked,
                };
                r.finished_at = Some(e.at);
                r.result_repr = e.result_repr.clone();
                r.exception = e.exception.clone();
                r.traceback = e.traceback.clone();
                r.has_envelope = e.envelope.is_some();
                let mut envs = self.envelopes.lock().unwrap();
                match &e.envelope {
                    Some(v) => envs.insert(e.task_id.clone(), v.clone()),
                    None => envs.remove(&e.task_id),
                };
                if e.kind == TaskEventKind::Retried {
                    // Order-independent (R14): attempt n failing means at least
                    // n + 1 retries, even if the retry copy was received first.
                    r.retries = match e.retries {
                        Some(n) => r.retries.max(n.saturating_add(1)),
                        None => r.retries.saturating_add(1),
                    };
                }
            }
        }
        Ok(())
    }

    async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, StoreError> {
        Ok(self
            .records
            .lock()
            .unwrap()
            .0
            .get(task_id)
            .map(|(_, r)| r.clone()))
    }

    async fn list(
        &self,
        bucket: Option<TaskBucket>,
        offset: usize,
        limit: usize,
    ) -> Result<(usize, Vec<TaskRecord>), StoreError> {
        let guard = self.records.lock().unwrap();
        let mut hits: Vec<&(u64, TaskRecord)> = guard
            .0
            .values()
            .filter(|(_, r)| bucket.is_none_or(|b| r.bucket() == b))
            .collect();
        hits.sort_by_key(|(seq, _)| std::cmp::Reverse(*seq));
        let page = hits
            .iter()
            .skip(offset)
            .take(limit)
            .map(|(_, r)| r.clone())
            .collect();
        Ok((hits.len(), page))
    }

    async fn claim_retry(&self, task_id: &str) -> Result<Option<RetryClaim>, StoreError> {
        let mut guard = self.records.lock().unwrap();
        let (recs, seq) = &mut *guard;
        let Some((at, r)) = recs.get_mut(task_id) else {
            return Ok(None);
        };
        let envelope = self.envelopes.lock().unwrap().get(task_id).cloned();
        let (TaskState::Failure, Some(envelope)) = (r.state, envelope) else {
            return Ok(None);
        };
        *seq += 1;
        *at = *seq;
        r.state = TaskState::Pending;
        let queue = r.queue.clone().unwrap_or_default();
        Ok(Some(RetryClaim { queue, envelope }))
    }

    async fn unclaim_retry(&self, task_id: &str) -> Result<(), StoreError> {
        let mut guard = self.records.lock().unwrap();
        if let Some((_, r)) = guard.0.get_mut(task_id)
            && r.state == TaskState::Pending
            && r.has_envelope
        {
            r.state = TaskState::Failure;
        }
        Ok(())
    }

    async fn delete(&self, task_id: &str) -> Result<bool, StoreError> {
        self.envelopes.lock().unwrap().remove(task_id);
        Ok(self.records.lock().unwrap().0.remove(task_id).is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::result::ResultMeta;
    use crate::state::{TaskBucket, TaskState};
    use chrono::Utc;
    use serde_json::json;
    use std::time::Duration;

    const ADD: &[u8] = include_bytes!("../tests/fixtures/celery-5.7/messages/add.json");

    fn ev(id: &str, kind: TaskEventKind) -> TaskEvent {
        TaskEvent {
            task_id: id.into(),
            kind,
            at: Utc::now(),
            name: Some("t.add".into()),
            queue: Some("celery".into()),
            worker: Some("w1".into()),
            args_repr: Some("(2, 3)".into()),
            kwargs_repr: Some("{}".into()),
            retries: Some(0),
            eta: None,
            result_repr: None,
            exception: None,
            traceback: None,
            envelope: None,
        }
    }

    #[tokio::test]
    async fn memory_broker_receive_then_ack() {
        let b = MemoryBroker::new();
        b.push("celery", ADD);
        let d = b
            .receive(&["celery".into()], Duration::from_millis(50))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(d.queue, "celery");
        assert_eq!(b.unacked_count(), 1);
        b.ack(&d.tag).await.unwrap();
        assert_eq!(b.unacked_count(), 0);
    }

    #[tokio::test]
    async fn memory_requeue_to_back() {
        let b = MemoryBroker::new();
        let msg = |id: &str| {
            let mut v: serde_json::Value = serde_json::from_slice(ADD).unwrap();
            v["headers"]["id"] = json!(id);
            v["properties"]["delivery_tag"] = json!(format!("tag-{id}"));
            serde_json::to_vec(&v).unwrap()
        };
        b.push("celery", &msg("a"));
        b.push("celery", &msg("b"));
        let q = ["celery".to_string()];
        let a = b.receive(&q, Duration::ZERO).await.unwrap().unwrap();
        b.requeue(&a.tag).await.unwrap();
        let next = b.receive(&q, Duration::ZERO).await.unwrap().unwrap();
        assert_eq!(next.message.id, "b");
        let again = b.receive(&q, Duration::ZERO).await.unwrap().unwrap();
        assert_eq!(again.message.id, "a");
        assert!(again.message.delivery_info.redelivered);
    }

    #[tokio::test]
    async fn memory_broker_restore_sets_redelivered_and_timeout() {
        let b = MemoryBroker::new();
        let qs = ["celery".to_string()];
        assert!(
            b.receive(&qs, Duration::from_millis(20))
                .await
                .unwrap()
                .is_none()
        );
        b.push("celery", ADD);
        let d = b
            .receive(&qs, Duration::from_millis(50))
            .await
            .unwrap()
            .unwrap();
        b.restore(&d.tag).await.unwrap();
        assert_eq!((b.unacked_count(), b.queue_len("celery")), (0, 1));
        let d2 = b
            .receive(&qs, Duration::from_millis(50))
            .await
            .unwrap()
            .unwrap();
        assert!(d2.message.delivery_info.redelivered);
    }

    #[tokio::test]
    async fn memory_broker_drops_garbage() {
        let b = MemoryBroker::new();
        b.push("celery", b"not json");
        let qs = ["celery".to_string()];
        assert!(
            b.receive(&qs, Duration::from_millis(20))
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!((b.unacked_count(), b.queue_len("celery")), (0, 0));
    }

    #[tokio::test]
    async fn memory_backend_never_overwrites_success() {
        let be = MemoryBackend::new();
        let ok = ResultMeta::success("a".into(), json!(5), Utc::now());
        assert_eq!(be.store(&ok).await.unwrap(), StoreOutcome::Stored);
        let rev = ResultMeta::revoked("a".into(), Utc::now());
        assert_eq!(
            be.store(&rev).await.unwrap(),
            StoreOutcome::SkippedAlreadySucceeded
        );
        assert_eq!(be.stored("a").unwrap().status, TaskState::Success);
        assert_eq!(be.get("a").await.unwrap().unwrap().result, json!(5));
    }

    #[tokio::test]
    async fn wait_returns_ready_meta_published_later() {
        let be = std::sync::Arc::new(MemoryBackend::new());
        let b2 = be.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            b2.store(&ResultMeta::success("w".into(), json!(1), Utc::now()))
                .await
                .unwrap();
        });
        let got = be.wait("w", Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(got.unwrap().result, json!(1));
    }

    #[tokio::test]
    async fn wait_finds_result_stored_before_subscribe() {
        let be = MemoryBackend::new();
        be.store(&ResultMeta::success("s".into(), json!(2), Utc::now()))
            .await
            .unwrap();
        let got = be.wait("s", Some(Duration::from_millis(10))).await.unwrap();
        assert_eq!(got.unwrap().result, json!(2));
    }

    #[tokio::test]
    async fn wait_skips_retry_state() {
        let be = std::sync::Arc::new(MemoryBackend::new());
        let exc = crate::result::ExceptionInfo {
            exc_type: "RuntimeError".into(),
            exc_message: vec![json!("x")],
            exc_module: "builtins".into(),
        };
        be.store(&ResultMeta::retry("r".into(), exc, None))
            .await
            .unwrap();
        let b2 = be.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            b2.store(&ResultMeta::success("r".into(), json!(3), Utc::now()))
                .await
                .unwrap();
        });
        let got = be.wait("r", Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(got.unwrap().status, TaskState::Success);
    }

    #[tokio::test]
    async fn wait_times_out_with_none() {
        let be = MemoryBackend::new();
        let got = be.wait("t", Some(Duration::from_millis(20))).await.unwrap();
        assert!(got.is_none());
    }

    #[tokio::test]
    async fn state_store_merges_lifecycle() {
        let s = MemoryStateStore::new();
        for k in [
            TaskEventKind::Received,
            TaskEventKind::Started,
            TaskEventKind::Succeeded,
        ] {
            s.record(&ev("a", k)).await.unwrap();
        }
        let r = s.get("a").await.unwrap().unwrap();
        assert_eq!(r.state, TaskState::Success);
        assert!(r.received_at.is_some() && r.started_at.is_some() && r.finished_at.is_some());
        assert_eq!(r.worker.as_deref(), Some("w1"));
    }

    #[tokio::test]
    async fn state_store_retry_then_received() {
        let s = MemoryStateStore::new();
        s.record(&ev("a", TaskEventKind::Received)).await.unwrap();
        s.record(&ev("a", TaskEventKind::Retried)).await.unwrap();
        s.record(&ev("a", TaskEventKind::Received)).await.unwrap();
        let r = s.get("a").await.unwrap().unwrap();
        assert_eq!(r.state, TaskState::Received);
        assert_eq!(r.retries, 1);
    }

    #[tokio::test]
    async fn state_store_retry_copy_received_before_retried() {
        // The republished retry (retries=1) is received before the failing
        // attempt's (retries=0) Retried is recorded: still counts once, and
        // the record stays on the newer attempt.
        let s = MemoryStateStore::new();
        s.record(&ev("a", TaskEventKind::Received)).await.unwrap();
        s.record(&ev("a", TaskEventKind::Started)).await.unwrap();
        let copy = TaskEvent {
            retries: Some(1),
            ..ev("a", TaskEventKind::Received)
        };
        s.record(&copy).await.unwrap();
        s.record(&ev("a", TaskEventKind::Retried)).await.unwrap();
        let r = s.get("a").await.unwrap().unwrap();
        assert_eq!((r.state, r.retries), (TaskState::Received, 1));
    }

    #[tokio::test]
    async fn late_retried_never_overwrites_a_newer_attempt() {
        // countdown=0: the next attempt (retries=1) succeeds before the first
        // attempt's Retried is recorded. The dashboard must show SUCCESS.
        let s = MemoryStateStore::new();
        s.record(&ev("a", TaskEventKind::Received)).await.unwrap();
        s.record(&ev("a", TaskEventKind::Started)).await.unwrap();
        let next = |kind| TaskEvent {
            retries: Some(1),
            ..ev("a", kind)
        };
        s.record(&next(TaskEventKind::Received)).await.unwrap();
        s.record(&next(TaskEventKind::Started)).await.unwrap();
        let ok = TaskEvent {
            result_repr: Some("5".into()),
            ..next(TaskEventKind::Succeeded)
        };
        s.record(&ok).await.unwrap();
        let before = s.get("a").await.unwrap().unwrap();
        let late = TaskEvent {
            exception: Some(crate::result::ExceptionInfo {
                exc_type: "Retry".into(),
                exc_message: vec![],
                exc_module: "celery.exceptions".into(),
            }),
            traceback: Some("tb".into()),
            ..ev("a", TaskEventKind::Retried)
        };
        s.record(&late).await.unwrap();
        let r = s.get("a").await.unwrap().unwrap();
        assert_eq!(r.state, TaskState::Success);
        assert_eq!(r.retries, 1);
        assert_eq!(r.result_repr.as_deref(), Some("5"));
        assert_eq!(r.exception, None);
        assert_eq!(r.finished_at, before.finished_at);
    }

    #[tokio::test]
    async fn queued_creates_pending_and_never_overwrites() {
        let s = MemoryStateStore::new();
        s.record(&ev("a", TaskEventKind::Queued)).await.unwrap();
        let r = s.get("a").await.unwrap().unwrap();
        assert_eq!(
            (r.state, r.name.as_deref()),
            (TaskState::Pending, Some("t.add"))
        );
        s.record(&ev("a", TaskEventKind::Started)).await.unwrap();
        s.record(&ev("a", TaskEventKind::Queued)).await.unwrap();
        assert_eq!(s.get("a").await.unwrap().unwrap().state, TaskState::Started);
    }

    #[tokio::test]
    async fn list_filters_by_bucket_newest_first() {
        let s = MemoryStateStore::new();
        let eta = Some(Utc::now());
        s.record(&TaskEvent {
            eta,
            ..ev("held", TaskEventKind::Received)
        })
        .await
        .unwrap();
        s.record(&TaskEvent {
            eta,
            retries: Some(1),
            ..ev("retry", TaskEventKind::Received)
        })
        .await
        .unwrap();
        s.record(&ev("run", TaskEventKind::Received)).await.unwrap();
        s.record(&ev("done", TaskEventKind::Succeeded))
            .await
            .unwrap();
        // A held message received again without an ETA runs now.
        s.record(&ev("held2", TaskEventKind::Received))
            .await
            .unwrap();
        s.record(&TaskEvent {
            eta,
            ..ev("held2", TaskEventKind::Received)
        })
        .await
        .unwrap();
        s.record(&ev("held2", TaskEventKind::Received))
            .await
            .unwrap();
        let ids = |p: (usize, Vec<TaskRecord>)| {
            (p.0, p.1.into_iter().map(|r| r.task_id).collect::<Vec<_>>())
        };
        let b = |b| s.list(Some(b), 0, 10);
        assert_eq!(
            ids(b(TaskBucket::Scheduled).await.unwrap()),
            (1, vec!["held".into()])
        );
        assert_eq!(
            ids(b(TaskBucket::Retry).await.unwrap()),
            (1, vec!["retry".into()])
        );
        assert_eq!(
            ids(b(TaskBucket::Running).await.unwrap()),
            (2, vec!["held2".into(), "run".into()])
        );
        assert_eq!(
            ids(s.list(None, 1, 2).await.unwrap()),
            (5, vec!["done".into(), "run".into()])
        );
    }

    async fn failed_with_envelope(s: &MemoryStateStore, id: &str) {
        s.record(&ev(id, TaskEventKind::Received)).await.unwrap();
        let failed = TaskEvent {
            envelope: Some(serde_json::from_slice(ADD).unwrap()),
            ..ev(id, TaskEventKind::Failed)
        };
        s.record(&failed).await.unwrap();
    }

    #[tokio::test]
    async fn retry_failed_publishes_once_and_leaves_failure() {
        let (s, b) = (MemoryStateStore::new(), MemoryBroker::new());
        failed_with_envelope(&s, "a").await;
        assert!(s.get("a").await.unwrap().unwrap().has_envelope);
        assert!(retry_failed(&s, &b, "a").await.unwrap());
        assert!(!retry_failed(&s, &b, "a").await.unwrap(), "double click");
        assert_eq!(b.queue_len("celery"), 1);
        assert_eq!(s.get("a").await.unwrap().unwrap().state, TaskState::Pending);
        // Not retryable: unknown id, or a failure with no stored message.
        s.record(&ev("bare", TaskEventKind::Failed)).await.unwrap();
        assert!(!retry_failed(&s, &b, "bare").await.unwrap());
        assert!(!retry_failed(&s, &b, "nope").await.unwrap());
        // A later attempt that succeeds drops the stored message.
        s.record(&ev("a", TaskEventKind::Succeeded)).await.unwrap();
        assert!(!s.get("a").await.unwrap().unwrap().has_envelope);
    }

    struct DownPublisher;
    #[async_trait]
    impl Publisher for DownPublisher {
        async fn publish(&self, _: &str, _: &Value) -> Result<(), BrokerError> {
            Err(BrokerError::Message("down".into()))
        }
    }

    #[tokio::test]
    async fn retry_failed_unclaims_when_publish_fails() {
        let s = MemoryStateStore::new();
        failed_with_envelope(&s, "a").await;
        assert!(retry_failed(&s, &DownPublisher, "a").await.is_err());
        assert_eq!(s.get("a").await.unwrap().unwrap().state, TaskState::Failure);
    }

    #[tokio::test]
    async fn delete_removes_the_record() {
        let s = MemoryStateStore::new();
        failed_with_envelope(&s, "a").await;
        assert!(s.delete("a").await.unwrap());
        assert!(!s.delete("a").await.unwrap());
        assert!(s.get("a").await.unwrap().is_none());
    }
}
