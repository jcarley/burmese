//! The consumer loop: broker → executor → result backend + task-state store.
//!
//! One loop owns receiving. It first holds a free executor slot, then receives
//! one message, so no message is taken from the broker while nothing could run
//! it (the slot is the prefetch). Per delivery:
//!
//! 1. record `Received` (for a task run at once, in its job, off the receive
//!    loop: one Redis round trip fewer between receives);
//! 2. unregistered task: ack, store `NotRegistered` failure (Celery's
//!    `on_unknown_task`);
//! 3. expired: ack, store `REVOKED`;
//! 4. ETA in the future: hold it in memory, unacked, until due (then re-check
//!    `expires`). A task over its `rate_limit` is held the same way until its
//!    token bucket has a token; at most `concurrency` such messages are held,
//!    and while that many are, nothing more is received;
//! 5. otherwise ack (early, as Celery does, unless the task is `acks_late`),
//!    record `Started` and run it on the held slot in a spawned task that
//!    stores the result, records the outcome and, for `acks_late`, acks or
//!    requeues (see [`settle`]).
//!
//! [`Broker::receive`] is not cancel-safe, so it is never raced against the
//! shutdown token: it is called with a short timeout and the token is checked
//! between calls. [`Executor::acquire`] is cancel-safe and is raced against the
//! token. A started [`Slot::run`] is never cancelled.
use crate::config::WorkerConfig;
use crate::error::WorkerError;
use crate::options::TaskOptions;
use crate::pool::{Executor, Job, Outcome, OutcomeState, Slot};
use crate::rate::TokenBucket;
use burmese_core::protocol::TaskMessage;
use burmese_core::result::{ExceptionInfo, ResultMeta};
use burmese_core::traits::{
    Broker, Delivery, DeliveryTag, ResultBackend, TaskEvent, TaskEventKind, TaskStateStore,
    truncated_json,
};
use chrono::{DateTime, Utc};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::{JoinError, JoinSet};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// Longest single `receive`; bounds how late the loop notices shutdown.
const RECEIVE_TIMEOUT: Duration = Duration::from_secs(1);
/// Pause after a broker error before trying again.
const ERROR_BACKOFF: Duration = Duration::from_secs(1);
/// Bound on each shutdown `restore`, which retries without a cap under contention.
const RESTORE_TIMEOUT: Duration = Duration::from_secs(5);
/// Bound on all of warm shutdown's restores of ETA-held messages together.
const SHUTDOWN_RESTORE_DEADLINE: Duration = Duration::from_secs(30);
/// Length of the traceback kept in a task record (the stored result keeps it whole).
const TRACEBACK_MAX_CHARS: usize = 8192;

struct Inner {
    broker: Arc<dyn Broker>,
    backend: Arc<dyn ResultBackend>,
    store: Arc<dyn TaskStateStore>,
    executor: Arc<dyn Executor>,
    queues: Vec<String>,
    hostname: String,
    restore_interval: Duration,
    shutdown_timeout: Option<Duration>,
    /// Bound on rate-limited messages held at once.
    concurrency: usize,
    /// Set by [`Consumer::cold`].
    cold: AtomicBool,
    /// Jobs still running when `shutdown_timeout` expired; see
    /// [`Consumer::drain_detached`]. Each job holds an `Arc<Inner>`, so dropping
    /// the `Consumer` never aborts them.
    detached: Mutex<JoinSet<()>>,
}

pub struct Consumer {
    inner: Arc<Inner>,
}

/// An ETA or rate-limited message held in memory (still unacked) until it is due.
struct Held {
    expires: Option<Instant>,
    delivery: Delivery,
    /// Held for its task's rate limit (counted against `concurrency`).
    rate_limited: bool,
}

/// What to do with a delivery after the receive-time checks.
enum Accepted {
    /// Handled (acked and stored); nothing to run.
    Done,
    /// With its `Received` event, recorded by the job.
    Run(Delivery, Box<TaskEvent>),
    Hold {
        due: Instant,
        held: Held,
    },
}

impl Consumer {
    pub fn new(
        broker: Arc<dyn Broker>,
        backend: Arc<dyn ResultBackend>,
        store: Arc<dyn TaskStateStore>,
        executor: Arc<dyn Executor>,
        cfg: &WorkerConfig,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                broker,
                backend,
                store,
                executor,
                queues: cfg.queues.clone(),
                hostname: cfg.hostname.clone(),
                restore_interval: cfg.restore_interval,
                concurrency: cfg.sizing.concurrency.max(1),
                cold: AtomicBool::new(false),
                shutdown_timeout: cfg.shutdown_timeout,
                detached: Mutex::new(JoinSet::new()),
            }),
        }
    }

    /// Consume until `shutdown` is cancelled, then put ETA-held messages back
    /// on their queues and wait for running jobs (up to `shutdown_timeout`).
    ///
    /// Jobs still running when `shutdown_timeout` expires are not cancelled
    /// (that would lose their outcomes): they are kept for
    /// [`Self::drain_detached`]. The caller should then kill the pool, which
    /// resolves them as `WorkerLostError`, and call `drain_detached` so those
    /// results get stored. Don't drop this future before it returns: that
    /// cancels in-flight jobs.
    ///
    /// Transient broker/backend/store errors are logged; they never end the loop.
    pub async fn run(&self, shutdown: CancellationToken) -> Result<(), WorkerError> {
        tokio::join!(self.inner.sweep(&shutdown), self.inner.consume(&shutdown));
        Ok(())
    }

    /// Cold shutdown: from now on an `acks_late` job that fails (its process
    /// was killed) has its message restored to its queue at once, with no
    /// result stored. Early-acked jobs still store their failure.
    pub fn cold(&self) {
        self.inner.cold.store(true, Ordering::SeqCst);
    }

    /// How many jobs `run` left running at its shutdown timeout (without
    /// taking them, unlike [`Self::drain_detached`]).
    pub fn detached_count(&self) -> usize {
        self.inner.detached().len()
    }

    /// Waits up to `limit` for jobs `run` left running at its shutdown timeout,
    /// so their results are stored and recorded. Returns how many were still
    /// running at `limit`; those are detached and no longer awaitable.
    pub async fn drain_detached(&self, limit: Duration) -> usize {
        let mut jobs = std::mem::take(&mut *self.inner.detached());
        let _ = tokio::time::timeout(limit, async {
            while let Some(r) = jobs.join_next().await {
                log_join(r);
            }
        })
        .await;
        let left = jobs.len();
        if left > 0 {
            tracing::warn!("{left} task(s) still running after {limit:?}; giving up on them");
            jobs.detach_all();
        }
        left
    }
}

impl Inner {
    fn detached(&self) -> std::sync::MutexGuard<'_, JoinSet<()>> {
        self.detached.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Every `restore_interval`, redeliver messages past the visibility timeout.
    async fn sweep(&self, shutdown: &CancellationToken) {
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => return,
                _ = tokio::time::sleep(self.restore_interval) => {}
            }
            // Not raced against the token: let a started sweep finish.
            match self.broker.restore_visible().await {
                Ok(0) => {}
                Ok(n) => tracing::info!("restored {n} message(s) past the visibility timeout"),
                Err(e) => tracing::warn!("visibility sweep failed: {e}"),
            }
        }
    }

    async fn consume(self: &Arc<Self>, shutdown: &CancellationToken) {
        // Ordered by (due, arrival).
        let mut held: BTreeMap<(Instant, u64), Held> = BTreeMap::new();
        let mut seq = 0u64;
        let mut jobs: JoinSet<()> = JoinSet::new();
        let mut idle_slot: Option<Box<dyn Slot>> = None;
        let mut buckets: HashMap<String, TokenBucket> = HashMap::new();
        // How many entries of `held` are rate-limited.
        let mut limited = 0usize;

        loop {
            while let Some(r) = jobs.try_join_next() {
                log_join(r);
            }
            if shutdown.is_cancelled() {
                break;
            }
            let slot = match idle_slot.take() {
                Some(s) => s,
                None => tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    s = self.executor.acquire() => s,
                },
            };

            let now = Instant::now();
            if let Some(entry) = held.first_entry().filter(|e| e.key().0 <= now) {
                let h = entry.remove();
                if h.rate_limited {
                    limited -= 1;
                }
                if h.expires.is_some_and(|e| e <= now) {
                    self.revoke(&h.delivery).await;
                    idle_slot = Some(slot);
                } else if let Some(wait) = self.rate_wait(&mut buckets, &h.delivery, now) {
                    seq += 1;
                    limited += 1;
                    let h = Held {
                        rate_limited: true,
                        ..h
                    };
                    held.insert((now + wait, seq), h);
                    idle_slot = Some(slot);
                } else {
                    self.dispatch(slot, h.delivery, None, &mut jobs).await;
                }
                continue;
            }
            if limited >= self.concurrency {
                // Hold no more: wait for the first held message instead of receiving.
                let ((due, _), _) = held
                    .first_key_value()
                    .expect("rate-limited entries are held");
                let due = *due;
                idle_slot = Some(slot);
                tokio::select! {
                    _ = shutdown.cancelled() => {}
                    _ = tokio::time::sleep_until(due) => {}
                }
                continue;
            }

            let timeout = held
                .first_key_value()
                .map_or(RECEIVE_TIMEOUT, |((due, _), _)| {
                    due.saturating_duration_since(now).min(RECEIVE_TIMEOUT)
                });
            match self.broker.receive(&self.queues, timeout).await {
                Ok(None) => idle_slot = Some(slot),
                Ok(Some(d)) if shutdown.is_cancelled() => {
                    // Received as shutdown began: give it back instead of starting it.
                    self.restore(&d.tag).await;
                    drop(slot);
                    break;
                }
                Ok(Some(d)) => match self.accept(d).await {
                    Accepted::Done => idle_slot = Some(slot),
                    Accepted::Run(d, received) => {
                        let now = Instant::now();
                        match self.rate_wait(&mut buckets, &d, now) {
                            None => self.dispatch(slot, d, Some(received), &mut jobs).await,
                            Some(wait) => {
                                self.record(*received).await;
                                seq += 1;
                                limited += 1;
                                let expires =
                                    d.message.expires.map(|e| to_instant(e, Utc::now(), now));
                                let h = Held {
                                    expires,
                                    delivery: d,
                                    rate_limited: true,
                                };
                                held.insert((now + wait, seq), h);
                                idle_slot = Some(slot);
                            }
                        }
                    }
                    Accepted::Hold { due, held: h } => {
                        seq += 1;
                        held.insert((due, seq), h);
                        idle_slot = Some(slot);
                    }
                },
                Err(e) => {
                    tracing::error!("broker receive failed: {e}; retrying in 1s");
                    idle_slot = Some(slot);
                    tokio::select! {
                        _ = shutdown.cancelled() => {}
                        _ = tokio::time::sleep(ERROR_BACKOFF) => {}
                    }
                }
            }
        }

        // Shutdown: stop acquiring, give back ETA-held messages, drain running jobs.
        drop(idle_slot);
        let held: Vec<DeliveryTag> = held.into_values().map(|h| h.delivery.tag).collect();
        if !held.is_empty() {
            self.restore_held(&held).await;
        }
        if !jobs.is_empty() {
            tracing::info!("waiting for {} running task(s) to finish", jobs.len());
        }
        let drain = async {
            while let Some(r) = jobs.join_next().await {
                log_join(r);
            }
        };
        match self.shutdown_timeout {
            None => drain.await,
            Some(limit) => {
                if tokio::time::timeout(limit, drain).await.is_err() {
                    tracing::warn!(
                        "shutdown timeout ({limit:?}) reached with {} task(s) still running",
                        jobs.len()
                    );
                    // Don't abort them: a cancelled run loses its outcome. Whoever
                    // kills the pool next resolves them; drain_detached awaits them.
                    // That kill is a cold shutdown for them: acks_late ones are restored.
                    self.cold.store(true, Ordering::SeqCst);
                    let mut detached = self.detached();
                    let mut previous = std::mem::replace(&mut *detached, jobs);
                    previous.detach_all();
                }
            }
        }
    }

    /// `None` if `d`'s task may run now (taking a token), else how long until
    /// its rate limit allows it.
    fn rate_wait(
        &self,
        buckets: &mut HashMap<String, TokenBucket>,
        d: &Delivery,
        now: Instant,
    ) -> Option<Duration> {
        let task = &d.message.task;
        let rate = self.executor.options(task).rate_limit?;
        let bucket = buckets
            .entry(task.clone())
            .or_insert_with(|| TokenBucket::new(rate));
        if bucket.can_consume(now) {
            None
        } else {
            Some(bucket.expected_time(now))
        }
    }

    /// Steps 1–4: record, then reject unregistered/expired or hold an ETA.
    async fn accept(&self, d: Delivery) -> Accepted {
        let msg = &d.message;
        let received = TaskEvent {
            worker: Some(self.hostname.clone()),
            ..TaskEvent::from_message(msg, &d.queue, TaskEventKind::Received)
        };

        if !self.executor.registered().contains(&msg.task) {
            self.record(received).await;
            tracing::error!("Received unregistered task of type '{}'", msg.task);
            self.ack(&d.tag).await;
            let exc = ExceptionInfo {
                exc_type: "NotRegistered".into(),
                exc_message: vec![Value::String(msg.task.clone())],
                exc_module: "celery.exceptions".into(),
            };
            let meta = ResultMeta::failure(msg.id.clone(), exc.clone(), None, Utc::now());
            self.store_result(msg, meta).await;
            // Kept so the task can be retried from the dashboard once deployed.
            self.record(TaskEvent {
                exception: Some(exc),
                envelope: Some(d.envelope.raw.clone()),
                ..event(msg, TaskEventKind::Failed)
            })
            .await;
            return Accepted::Done;
        }

        let now_wall = Utc::now();
        if msg.expires.is_some_and(|e| e <= now_wall) {
            self.record(received).await;
            self.revoke(&d).await;
            return Accepted::Done;
        }
        match msg.eta.filter(|eta| *eta > now_wall) {
            Some(eta) => {
                // The ETA is recorded only while the message is held: the
                // dashboard shows it as Scheduled (or Retry, for a retry).
                self.record(TaskEvent {
                    eta: Some(eta),
                    ..received
                })
                .await;
                // Timers run on the tokio clock; convert once, here.
                let now = Instant::now();
                let due = to_instant(eta, now_wall, now);
                let expires = msg.expires.map(|e| to_instant(e, now_wall, now));
                tracing::debug!("task {}[{}] held until its eta {eta}", msg.task, msg.id);
                Accepted::Hold {
                    due,
                    held: Held {
                        expires,
                        delivery: d,
                        rate_limited: false,
                    },
                }
            }
            None => Accepted::Run(d, Box::new(received)),
        }
    }

    /// Steps 5–7: ack, record `Started`, run on `slot`, store and record the outcome.
    /// `received`: the `Received` event still to record (not for an ETA-held
    /// message, recorded when it was held).
    async fn dispatch(
        self: &Arc<Self>,
        slot: Box<dyn Slot>,
        d: Delivery,
        received: Option<Box<TaskEvent>>,
        jobs: &mut JoinSet<()>,
    ) {
        let msg = &d.message;
        if msg.embed.has_workflow() {
            tracing::warn!(
                "task {} carries callbacks/chain/chord; workflows are not supported until \
                 iteration 6 and will not be followed",
                msg.task
            );
        }
        let opts = self.executor.options(&msg.task);
        if !opts.acks_late {
            self.ack(&d.tag).await;
        }
        let job = build_job(&d, &self.hostname, &opts);
        let this = self.clone();
        jobs.spawn(async move {
            let (msg, envelope, tag) = (d.message, d.envelope.raw, d.tag);
            if let Some(received) = received {
                this.record(*received).await;
            }
            this.record(TaskEvent {
                worker: Some(this.hostname.clone()),
                ..event(&msg, TaskEventKind::Started)
            })
            .await;
            if opts.track_started && !ignores_result(&msg, &opts) {
                let meta = ResultMeta::started(msg.id.clone(), slot.pid(), &this.hostname);
                this.store_result(&msg, meta).await;
            }
            // Its own task, so a panic in the executor becomes a failure
            // result instead of an acked message stuck at STARTED.
            let outcome = match tokio::spawn(slot.run(job)).await {
                Ok(o) => o,
                Err(e) => runner_lost(&msg, e),
            };
            // Ignore, and Reject(requeue) of an acked message: nothing to store.
            let nothing_to_store = matches!(
                outcome.state,
                OutcomeState::Ignored | OutcomeState::Rejected { requeue: true }
            );
            if opts.acks_late
                && outcome.state == OutcomeState::Failure
                && this.cold.load(Ordering::SeqCst)
            {
                tracing::warn!("cold shutdown: restoring task {}[{}]", msg.task, msg.id);
                this.restore(&tag).await;
                return;
            }
            if opts.acks_late && settle(&opts, &outcome) == Settle::Requeue {
                let exc = outcome
                    .exception
                    .as_ref()
                    .map_or("", |e| e.exc_type.as_str());
                tracing::warn!("task {}[{}] requeued ({exc})", msg.task, msg.id);
                if exc == "TimeLimitExceeded" {
                    // Celery's on_timeout stores the failure before requeueing.
                    this.finish(&msg, envelope, outcome, &opts).await;
                }
                this.requeue(&tag).await;
                return;
            }
            if !nothing_to_store {
                this.finish(&msg, envelope, outcome, &opts).await;
            }
            if opts.acks_late {
                this.ack(&tag).await;
            }
        });
    }

    /// `envelope`: the message as received, stored with a failure for retrying.
    async fn finish(&self, msg: &TaskMessage, envelope: Value, o: Outcome, opts: &TaskOptions) {
        let exc = || {
            o.exception.clone().unwrap_or_else(|| ExceptionInfo {
                exc_type: "Exception".into(),
                exc_message: Vec::new(),
                exc_module: "builtins".into(),
            })
        };
        let (meta, ev) = match o.state {
            OutcomeState::Success => (
                ResultMeta::success(msg.id.clone(), o.result.clone(), Utc::now()),
                TaskEvent {
                    result_repr: Some(truncated_json(&o.result)),
                    ..event(msg, TaskEventKind::Succeeded)
                },
            ),
            OutcomeState::Ignored => return,
            OutcomeState::Failure | OutcomeState::Rejected { .. } => (
                ResultMeta::failure(msg.id.clone(), exc(), o.traceback.clone(), Utc::now()),
                TaskEvent {
                    exception: Some(exc()),
                    traceback: o.traceback.as_deref().map(record_traceback),
                    envelope: Some(envelope),
                    ..event(msg, TaskEventKind::Failed)
                },
            ),
            OutcomeState::Retry => (
                ResultMeta::retry(msg.id.clone(), exc(), o.traceback.clone()),
                TaskEvent {
                    exception: Some(exc()),
                    traceback: o.traceback.as_deref().map(record_traceback),
                    // The failing attempt's count; the store makes it n + 1 (R14).
                    retries: Some(msg.retries),
                    ..event(msg, TaskEventKind::Retried)
                },
            ),
        };
        let failed = matches!(
            o.state,
            OutcomeState::Failure | OutcomeState::Rejected { .. }
        );
        let store_error = failed && opts.store_errors_even_if_ignored;
        if !ignores_result(msg, opts) || store_error {
            self.store_result(msg, meta).await;
        }
        self.record(ev).await;
    }

    /// Ack, store `REVOKED` (expired) and record it.
    async fn revoke(&self, d: &Delivery) {
        let msg = &d.message;
        tracing::info!("discarding expired task {}[{}]", msg.task, msg.id);
        self.ack(&d.tag).await;
        self.store_result(msg, ResultMeta::revoked(msg.id.clone(), Utc::now()))
            .await;
        self.record(event(msg, TaskEventKind::Revoked)).await;
    }

    async fn ack(&self, tag: &DeliveryTag) {
        // Early ack: the task runs even if the ack fails (it may be redelivered
        // after the visibility timeout).
        if let Err(e) = self.broker.ack(tag).await {
            tracing::error!("ack of {} failed: {e}", tag.0);
        }
    }

    async fn requeue(&self, tag: &DeliveryTag) {
        if let Err(e) = self.broker.requeue(tag).await {
            tracing::error!("requeueing {} failed: {e}", tag.0);
        }
    }

    async fn restore(&self, tag: &DeliveryTag) {
        match tokio::time::timeout(RESTORE_TIMEOUT, self.broker.restore(tag)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::error!("restoring {} failed: {e}", tag.0),
            Err(_) => tracing::error!(
                "restoring {} timed out; the visibility sweep will redeliver it",
                tag.0
            ),
        }
    }

    /// Gives back ETA-held messages at warm shutdown: one connection, each
    /// restore bounded, and all of them within [`SHUTDOWN_RESTORE_DEADLINE`].
    /// What isn't restored stays unacked for the visibility sweep.
    async fn restore_held(&self, tags: &[DeliveryTag]) {
        let restores = self.broker.restore_many(tags, RESTORE_TIMEOUT);
        match tokio::time::timeout(SHUTDOWN_RESTORE_DEADLINE, restores).await {
            Ok(results) => {
                for (tag, r) in tags.iter().zip(results) {
                    if let Err(e) = r {
                        tracing::error!(
                            "restoring {} failed: {e}; the visibility sweep will redeliver it",
                            tag.0
                        );
                    }
                }
            }
            Err(_) => tracing::error!(
                "restoring {} ETA-held message(s) did not finish within \
                 {SHUTDOWN_RESTORE_DEADLINE:?}; the visibility sweep will redeliver the rest",
                tags.len()
            ),
        }
    }

    async fn store_result(&self, msg: &TaskMessage, mut meta: ResultMeta) {
        // Celery adds these to the stored meta when the request has them.
        meta.group_id = msg.group.clone();
        meta.parent_id = msg.parent_id.clone();
        if let Err(e) = self.backend.store(&meta).await {
            tracing::error!("storing the result of {} failed: {e}", msg.id);
        }
    }

    async fn record(&self, ev: TaskEvent) {
        if let Err(e) = self.store.record(&ev).await {
            tracing::warn!("recording {:?} for {} failed: {e}", ev.kind, ev.task_id);
        }
    }
}

/// What an `acks_late` task's message gets once its outcome is known, as
/// Celery 5.7's `Request.on_failure` decides it. (`reject(requeue=False)` is
/// an ack on Redis, so `acks_on_failure = false` acks too.)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Settle {
    Ack,
    Requeue,
}

fn settle(opts: &TaskOptions, o: &Outcome) -> Settle {
    if !opts.acks_late {
        return Settle::Ack;
    }
    match o.state {
        OutcomeState::Failure => {}
        OutcomeState::Rejected { requeue: true } => return Settle::Requeue,
        _ => return Settle::Ack,
    }
    let exc = o.exception.as_ref().map_or("", |e| e.exc_type.as_str());
    let requeue = (exc == "WorkerLostError" && opts.reject_on_worker_lost)
        || (exc == "TimeLimitExceeded" && !opts.acks_on_timeout);
    if requeue {
        Settle::Requeue
    } else {
        Settle::Ack
    }
}

/// Celery's `get_actual_ignore_result`: the message's flag or the task's.
fn ignores_result(msg: &TaskMessage, opts: &TaskOptions) -> bool {
    msg.ignore_result || opts.ignore_result
}

fn event(msg: &TaskMessage, kind: TaskEventKind) -> TaskEvent {
    TaskEvent::new(&msg.id, kind)
}

/// The outcome of a job whose runner panicked (Celery's `WorkerLostError`).
fn runner_lost(msg: &TaskMessage, e: JoinError) -> Outcome {
    let what = match e.try_into_panic() {
        Ok(p) => p
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| p.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "unknown panic".into()),
        Err(_) => "cancelled".into(),
    };
    tracing::error!("task {}[{}] runner panicked: {what}", msg.task, msg.id);
    Outcome {
        id: msg.id.clone(),
        state: OutcomeState::Failure,
        result: Value::Null,
        exception: Some(ExceptionInfo {
            exc_type: "WorkerLostError".into(),
            exc_message: vec![Value::String(format!("Task runner panicked: {what}"))],
            exc_module: "billiard.exceptions".into(),
        }),
        traceback: None,
    }
}

fn log_join(r: Result<(), JoinError>) {
    if let Err(e) = r {
        tracing::error!("task runner ended abnormally: {e}");
    }
}

/// The tokio instant `t` (wall clock) falls at; past times map to `now`.
fn to_instant(t: DateTime<Utc>, now_wall: DateTime<Utc>, now: Instant) -> Instant {
    now + (t - now_wall).to_std().unwrap_or(Duration::ZERO)
}

/// The end of `tb`, where the exception is, cut to [`TRACEBACK_MAX_CHARS`].
fn record_traceback(tb: &str) -> String {
    let skip = tb.chars().count().saturating_sub(TRACEBACK_MAX_CHARS);
    if skip == 0 {
        return tb.to_string();
    }
    let start = tb.char_indices().nth(skip).map_or(0, |(i, _)| i);
    format!("…{}", &tb[start..])
}

/// The job for `d`: `request` is Celery's request context, built like Celery's
/// `Request`: the message headers plus delivery details and the embed fields.
///
/// Time limits are the message's `timelimit` header (`[hard, soft]`), each
/// falling back to the task's option, as Celery's `Request` resolves them.
pub fn build_job(d: &Delivery, hostname: &str, opts: &TaskOptions) -> Job {
    let msg = &d.message;
    let mut req: Map<String, Value> = msg.headers.clone();
    let opt = |v: &Option<String>| v.clone().map_or(Value::Null, Value::String);
    for key in ["eta", "expires", "timelimit", "origin"] {
        req.entry(key).or_insert(Value::Null);
    }
    req.insert("id".into(), json!(msg.id));
    req.insert("task".into(), json!(msg.task));
    req.insert("retries".into(), json!(msg.retries));
    req.insert("root_id".into(), opt(&msg.root_id));
    req.insert("parent_id".into(), opt(&msg.parent_id));
    req.insert("group".into(), opt(&msg.group));
    req.insert(
        "delivery_info".into(),
        json!({
            "exchange": msg.delivery_info.exchange,
            "routing_key": msg.delivery_info.routing_key,
            "priority": msg.priority.unwrap_or(0),
            "redelivered": msg.delivery_info.redelivered,
        }),
    );
    req.insert("reply_to".into(), opt(&msg.reply_to));
    req.insert("correlation_id".into(), opt(&msg.correlation_id));
    req.insert("hostname".into(), json!(hostname));
    let embed = |v: &Option<Value>| v.clone().unwrap_or(Value::Null);
    req.insert("callbacks".into(), embed(&msg.embed.callbacks));
    req.insert("errbacks".into(), embed(&msg.embed.errbacks));
    req.insert("chain".into(), embed(&msg.embed.chain));
    req.insert("chord".into(), embed(&msg.embed.chord));
    Job {
        id: msg.id.clone(),
        task: msg.task.clone(),
        args: msg.args.clone(),
        kwargs: msg.kwargs.clone(),
        request: Value::Object(req),
        time_limit: positive(msg.timelimit.0).or(opts.time_limit),
        soft_time_limit: positive(msg.timelimit.1).or(opts.soft_time_limit),
    }
}

/// Celery's `limit or task.limit`: an unset or zero header value falls back.
fn positive(v: Option<f64>) -> Option<f64> {
    v.filter(|v| *v > 0.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options::TaskOptions;
    use crate::pool::{OutcomeState, Slot};
    use base64::Engine;
    use burmese_core::memory::{MemoryBackend, MemoryBroker, MemoryStateStore};
    use burmese_core::state::TaskState;
    use chrono::DateTime;
    use serde_json::json;
    use std::collections::{HashMap, HashSet};
    use std::sync::Mutex;
    use tokio::sync::{OwnedSemaphorePermit, Semaphore};
    use tokio::task::JoinHandle;
    use tokio::time::Instant;

    type Script = Box<dyn Fn(&Job) -> Outcome + Send + Sync>;

    struct FakeExecutor {
        registered: HashSet<String>,
        permits: Arc<Semaphore>,
        script: Script,
        /// When set, every job waits for a permit from here before returning.
        gate: Option<Arc<Semaphore>>,
        runs: Mutex<Vec<(Job, Instant)>>,
        options: HashMap<String, TaskOptions>,
    }

    impl FakeExecutor {
        fn new(concurrency: usize, script: Script) -> Self {
            Self {
                registered: ["t.add", "t.boom", "t.retry", "t.block"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
                permits: Arc::new(Semaphore::new(concurrency)),
                script,
                gate: None,
                runs: Mutex::new(Vec::new()),
                options: HashMap::new(),
            }
        }

        fn run_count(&self) -> usize {
            self.runs.lock().unwrap().len()
        }
    }

    struct FakeSlot {
        exec: Arc<FakeExecutor>,
        _permit: OwnedSemaphorePermit,
    }

    /// `Executor` over an `Arc` so slots can reach back into the executor.
    struct ArcExec(Arc<FakeExecutor>);

    #[async_trait::async_trait]
    impl Executor for ArcExec {
        fn registered(&self) -> &HashSet<String> {
            &self.0.registered
        }

        fn options(&self, task: &str) -> TaskOptions {
            self.0.options.get(task).cloned().unwrap_or_default()
        }

        async fn acquire(&self) -> Box<dyn Slot> {
            let permit = self.0.permits.clone().acquire_owned().await.unwrap();
            Box::new(FakeSlot {
                exec: self.0.clone(),
                _permit: permit,
            })
        }
    }

    #[async_trait::async_trait]
    impl Slot for FakeSlot {
        async fn run(self: Box<Self>, job: Job) -> Outcome {
            self.exec
                .runs
                .lock()
                .unwrap()
                .push((job.clone(), Instant::now()));
            if let Some(gate) = &self.exec.gate {
                gate.acquire().await.unwrap().forget();
            }
            (self.exec.script)(&job)
        }
    }

    fn outcome(job: &Job, state: OutcomeState, result: Value) -> Outcome {
        let exception = (state != OutcomeState::Success).then(|| ExceptionInfo {
            exc_type: "RuntimeError".into(),
            exc_message: vec![json!("nope")],
            exc_module: "builtins".into(),
        });
        Outcome {
            id: job.id.clone(),
            state,
            result: if state == OutcomeState::Success {
                result
            } else {
                Value::Null
            },
            exception,
            traceback: (state != OutcomeState::Success).then(|| "Traceback...".to_string()),
        }
    }

    fn add_script() -> Script {
        Box::new(|job| {
            let sum: i64 = job.args.iter().filter_map(Value::as_i64).sum();
            outcome(job, OutcomeState::Success, json!(sum))
        })
    }

    #[derive(Default)]
    struct Msg {
        eta: Option<DateTime<Utc>>,
        expires: Option<DateTime<Utc>>,
        ignore_result: bool,
        argsrepr: bool,
    }

    fn message(id: &str, task: &str, args: Value, m: Msg) -> Vec<u8> {
        let body =
            json!([args, {}, {"callbacks": null, "errbacks": null, "chain": null, "chord": null}]);
        let body = base64::engine::general_purpose::STANDARD.encode(body.to_string());
        let ts = |t: Option<DateTime<Utc>>| t.map(|t| t.to_rfc3339());
        let mut headers = json!({
            "lang": "py", "task": task, "id": id, "shadow": null,
            "eta": ts(m.eta), "expires": ts(m.expires), "group": null, "group_index": null,
            "retries": 0, "timelimit": [null, null], "root_id": id, "parent_id": null,
            "origin": "gen1@host", "ignore_result": m.ignore_result, "stamps": {},
        });
        if m.argsrepr {
            headers["argsrepr"] = json!("(2, 3)");
            headers["kwargsrepr"] = json!("{}");
        }
        json!({
            "body": body,
            "content-encoding": "utf-8",
            "content-type": "application/json",
            "headers": headers,
            "properties": {
                "correlation_id": id,
                "reply_to": "reply-1",
                "delivery_mode": 2,
                "delivery_info": {"exchange": "", "routing_key": "celery"},
                "priority": 0,
                "body_encoding": "base64",
                "delivery_tag": format!("tag-{id}"),
            },
        })
        .to_string()
        .into_bytes()
    }

    struct Harness {
        broker: Arc<MemoryBroker>,
        backend: Arc<MemoryBackend>,
        store: Arc<MemoryStateStore>,
        exec: Arc<FakeExecutor>,
        consumer: Arc<Consumer>,
        shutdown: CancellationToken,
        handle: JoinHandle<Result<(), WorkerError>>,
    }

    fn cfg() -> WorkerConfig {
        let mut cfg = WorkerConfig::new("proj", "python");
        cfg.hostname = "burmese@test".into();
        cfg
    }

    fn start(broker: Arc<MemoryBroker>, exec: FakeExecutor) -> Harness {
        start_with(broker, exec, cfg())
    }

    fn start_with(broker: Arc<MemoryBroker>, exec: FakeExecutor, cfg: WorkerConfig) -> Harness {
        let backend = Arc::new(MemoryBackend::new());
        let store = Arc::new(MemoryStateStore::new());
        let exec = Arc::new(exec);
        let consumer = Arc::new(Consumer::new(
            broker.clone(),
            backend.clone(),
            store.clone(),
            Arc::new(ArcExec(exec.clone())),
            &cfg,
        ));
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        let c = consumer.clone();
        let handle = tokio::spawn(async move { c.run(token).await });
        Harness {
            broker,
            backend,
            store,
            exec,
            consumer,
            shutdown,
            handle,
        }
    }

    impl Harness {
        async fn record(&self, id: &str) -> Option<burmese_core::traits::TaskRecord> {
            self.store.get(id).await.unwrap()
        }

        /// Polls (in virtual time) until `id` reaches `state`.
        async fn wait_state(&self, id: &str, state: TaskState) {
            for _ in 0..1000 {
                if self.record(id).await.is_some_and(|r| r.state == state) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("{id} never reached {state:?}: {:?}", self.record(id).await);
        }

        async fn stop(self) {
            self.shutdown.cancel();
            self.handle.await.unwrap().unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn success_path_acks_records_and_stores() {
        let broker = Arc::new(MemoryBroker::new());
        broker.push(
            "celery",
            &message("a", "t.add", json!([2, 3]), Msg::default()),
        );
        let h = start(broker, FakeExecutor::new(2, add_script()));
        h.wait_state("a", TaskState::Success).await;
        assert_eq!(h.broker.unacked_count(), 0);
        let meta = h.backend.stored("a").unwrap();
        assert_eq!(
            (meta.status, meta.result.clone()),
            (TaskState::Success, json!(5))
        );
        let r = h.record("a").await.unwrap();
        assert!(r.started_at.is_some() && r.received_at.is_some());
        // Recorded in the job now, but still received first.
        assert!(r.received_at <= r.started_at);
        assert_eq!(r.eta, None, "an ETA is recorded only while held");
        assert_eq!(r.worker.as_deref(), Some("burmese@test"));
        assert_eq!(r.name.as_deref(), Some("t.add"));
        assert_eq!(r.queue.as_deref(), Some("celery"));
        // No argsrepr header: JSON of the args.
        assert_eq!(r.args_repr.as_deref(), Some("[2,3]"));
        assert_eq!(r.kwargs_repr.as_deref(), Some("{}"));
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn argsrepr_comes_from_headers() {
        let broker = Arc::new(MemoryBroker::new());
        let m = Msg {
            argsrepr: true,
            ..Msg::default()
        };
        broker.push("celery", &message("a", "t.add", json!([2, 3]), m));
        let h = start(broker, FakeExecutor::new(1, add_script()));
        h.wait_state("a", TaskState::Success).await;
        assert_eq!(
            h.record("a").await.unwrap().args_repr.as_deref(),
            Some("(2, 3)")
        );
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn failure_path_stores_failure() {
        let broker = Arc::new(MemoryBroker::new());
        broker.push("celery", &message("b", "t.boom", json!([]), Msg::default()));
        let script: Script = Box::new(|job| outcome(job, OutcomeState::Failure, Value::Null));
        let h = start(broker, FakeExecutor::new(1, script));
        h.wait_state("b", TaskState::Failure).await;
        let meta = h.backend.stored("b").unwrap();
        assert_eq!(meta.status, TaskState::Failure);
        assert_eq!(meta.result["exc_type"], json!("RuntimeError"));
        assert_eq!(meta.traceback.as_deref(), Some("Traceback..."));
        assert!(meta.date_done.is_some());
        let r = h.record("b").await.unwrap();
        assert!(r.has_envelope, "kept for a dashboard retry");
        assert_eq!(r.exception.unwrap().exc_type, "RuntimeError");
        assert_eq!(h.broker.unacked_count(), 0);
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn retry_path_stores_retry_state() {
        let broker = Arc::new(MemoryBroker::new());
        broker.push(
            "celery",
            &message("c", "t.retry", json!([]), Msg::default()),
        );
        let script: Script = Box::new(|job| outcome(job, OutcomeState::Retry, Value::Null));
        let h = start(broker, FakeExecutor::new(1, script));
        h.wait_state("c", TaskState::Retry).await;
        let meta = h.backend.stored("c").unwrap();
        assert_eq!(meta.status, TaskState::Retry);
        assert_eq!(meta.result["exc_message"], json!(["nope"]));
        assert!(meta.date_done.is_none());
        let r = h.record("c").await.unwrap();
        assert_eq!((r.retries, r.has_envelope), (1, false));
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn unregistered_task_acked_and_fails_not_registered() {
        let broker = Arc::new(MemoryBroker::new());
        broker.push(
            "celery",
            &message("d", "nope.missing", json!([]), Msg::default()),
        );
        let h = start(broker, FakeExecutor::new(1, add_script()));
        h.wait_state("d", TaskState::Failure).await;
        let meta = h.backend.stored("d").unwrap();
        assert_eq!(meta.status, TaskState::Failure);
        assert_eq!(
            meta.result,
            json!({"exc_type": "NotRegistered", "exc_message": ["nope.missing"], "exc_module": "celery.exceptions"})
        );
        assert!(h.record("d").await.unwrap().has_envelope);
        assert_eq!(meta.traceback, None);
        assert_eq!(h.broker.unacked_count(), 0);
        assert_eq!(h.exec.run_count(), 0);
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn expired_task_is_revoked_without_running() {
        let broker = Arc::new(MemoryBroker::new());
        let m = Msg {
            expires: Some(Utc::now() - chrono::Duration::seconds(5)),
            ..Msg::default()
        };
        broker.push("celery", &message("e", "t.add", json!([1, 1]), m));
        let h = start(broker, FakeExecutor::new(1, add_script()));
        h.wait_state("e", TaskState::Revoked).await;
        let meta = h.backend.stored("e").unwrap();
        assert_eq!(meta.status, TaskState::Revoked);
        assert_eq!(meta.result["exc_type"], json!("TaskRevokedError"));
        assert_eq!(h.broker.unacked_count(), 0);
        assert_eq!(h.exec.run_count(), 0);
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn eta_task_held_then_run() {
        let broker = Arc::new(MemoryBroker::new());
        let m = Msg {
            eta: Some(Utc::now() + chrono::Duration::milliseconds(300)),
            ..Msg::default()
        };
        broker.push("celery", &message("f", "t.add", json!([1, 2]), m));
        let t0 = Instant::now();
        let h = start(broker, FakeExecutor::new(1, add_script()));
        h.wait_state("f", TaskState::Received).await;
        let r = h.record("f").await.unwrap();
        assert_eq!(r.bucket(), burmese_core::state::TaskBucket::Scheduled);
        tokio::time::advance(Duration::from_millis(100)).await;
        assert!(t0.elapsed() < Duration::from_millis(300));
        assert_eq!(h.broker.unacked_count(), 1, "held unacked before the eta");
        assert_eq!(h.exec.run_count(), 0);
        h.wait_state("f", TaskState::Success).await;
        let ran_at = h.exec.runs.lock().unwrap()[0].1;
        // Lenient: real time between the test's and the consumer's Utc::now()
        // shortens the virtual delay. The +100ms checks above prove the hold.
        assert!(
            ran_at - t0 >= Duration::from_millis(200),
            "{:?}",
            ran_at - t0
        );
        assert!(
            ran_at - t0 < Duration::from_millis(400),
            "{:?}",
            ran_at - t0
        );
        assert_eq!(h.broker.unacked_count(), 0);
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn eta_task_expiring_while_held_is_revoked() {
        let broker = Arc::new(MemoryBroker::new());
        let m = Msg {
            eta: Some(Utc::now() + chrono::Duration::milliseconds(300)),
            expires: Some(Utc::now() + chrono::Duration::milliseconds(100)),
            ..Msg::default()
        };
        broker.push("celery", &message("g", "t.add", json!([1, 2]), m));
        let h = start(broker, FakeExecutor::new(1, add_script()));
        h.wait_state("g", TaskState::Revoked).await;
        assert_eq!(h.exec.run_count(), 0);
        assert_eq!(h.broker.unacked_count(), 0);
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_restores_eta_held() {
        let broker = Arc::new(MemoryBroker::new());
        let m = Msg {
            eta: Some(Utc::now() + chrono::Duration::hours(1)),
            ..Msg::default()
        };
        broker.push("celery", &message("h", "t.add", json!([1, 2]), m));
        let h = start(broker, FakeExecutor::new(1, add_script()));
        h.wait_state("h", TaskState::Received).await;
        assert_eq!(
            (h.broker.queue_len("celery"), h.broker.unacked_count()),
            (0, 1)
        );
        let broker = h.broker.clone();
        let exec = h.exec.clone();
        h.stop().await;
        assert_eq!(broker.queue_len("celery"), 1);
        assert_eq!(broker.unacked_count(), 0);
        assert_eq!(exec.run_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn ignore_result_skips_store() {
        let broker = Arc::new(MemoryBroker::new());
        let m = Msg {
            ignore_result: true,
            ..Msg::default()
        };
        broker.push("celery", &message("i", "t.add", json!([2, 3]), m));
        let h = start(broker, FakeExecutor::new(1, add_script()));
        h.wait_state("i", TaskState::Success).await;
        assert!(h.backend.stored("i").is_none());
        assert_eq!(h.broker.unacked_count(), 0);
        h.stop().await;
    }

    fn late(f: impl FnOnce(&mut TaskOptions)) -> TaskOptions {
        let mut o = TaskOptions {
            acks_late: true,
            ..TaskOptions::default()
        };
        f(&mut o);
        o
    }

    fn failed(job: &Job, exc_type: &str) -> Outcome {
        Outcome {
            exception: Some(ExceptionInfo {
                exc_type: exc_type.into(),
                exc_message: vec![],
                exc_module: "billiard.exceptions".into(),
            }),
            ..outcome(job, OutcomeState::Failure, Value::Null)
        }
    }

    fn some_job() -> Job {
        Job {
            id: "x".into(),
            task: "t.block".into(),
            args: vec![],
            kwargs: Map::new(),
            request: Value::Null,
            time_limit: None,
            soft_time_limit: None,
        }
    }

    #[tokio::test]
    async fn build_job_time_limits_header_then_task() {
        let raw = message("tl", "t.add", json!([]), Msg::default());
        let mut v: Value = serde_json::from_slice(&raw).unwrap();
        v["headers"]["timelimit"] = json!([30, null]);
        let b = MemoryBroker::new();
        b.push("celery", v.to_string().as_bytes());
        let d = b
            .receive(&["celery".into()], Duration::ZERO)
            .await
            .unwrap()
            .unwrap();
        let opts = TaskOptions {
            time_limit: Some(10.0),
            soft_time_limit: Some(5.0),
            ..TaskOptions::default()
        };
        let job = build_job(&d, "burmese@test", &opts);
        assert_eq!(job.time_limit, Some(30.0), "the header wins");
        assert_eq!(job.soft_time_limit, Some(5.0), "null header: the task's");
        let job = build_job(&d, "burmese@test", &TaskOptions::default());
        assert_eq!(job.soft_time_limit, None);
    }

    #[test]
    fn settle_table() {
        let j = some_job();
        let lost = failed(&j, "WorkerLostError");
        let timeout = failed(&j, "TimeLimitExceeded");
        let boom = failed(&j, "ValueError");
        let ok = outcome(&j, OutcomeState::Success, json!(1));
        let early = TaskOptions::default();
        assert_eq!(settle(&early, &lost), Settle::Ack);
        assert_eq!(settle(&late(|_| {}), &lost), Settle::Ack);
        assert_eq!(
            settle(&late(|o| o.reject_on_worker_lost = true), &lost),
            Settle::Requeue
        );
        assert_eq!(settle(&late(|_| {}), &ok), Settle::Ack);
        assert_eq!(
            settle(&late(|o| o.acks_on_failure = false), &boom),
            Settle::Ack
        );
        assert_eq!(settle(&early, &timeout), Settle::Ack);
    }

    #[test]
    fn acks_late_timeout_requeues_unless_acks_on_timeout() {
        let timeout = failed(&some_job(), "TimeLimitExceeded");
        assert_eq!(settle(&late(|_| {}), &timeout), Settle::Ack);
        assert_eq!(
            settle(&late(|o| o.acks_on_timeout = false), &timeout),
            Settle::Requeue
        );
    }

    #[tokio::test(start_paused = true)]
    async fn acks_late_acks_after_the_outcome() {
        let broker = Arc::new(MemoryBroker::new());
        broker.push(
            "celery",
            &message("l", "t.block", json!([]), Msg::default()),
        );
        let gate = Arc::new(Semaphore::new(0));
        let mut exec = FakeExecutor::new(1, add_script());
        exec.gate = Some(gate.clone());
        exec.options.insert("t.block".into(), late(|_| {}));
        let h = start(broker, exec);
        h.wait_state("l", TaskState::Started).await;
        assert_eq!(
            h.broker.unacked_count(),
            1,
            "acks_late: unacked while running"
        );
        gate.add_permits(1);
        h.wait_state("l", TaskState::Success).await;
        assert_eq!(h.broker.unacked_count(), 0);
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn acks_late_worker_lost_requeues_with_reject_on_worker_lost() {
        let broker = Arc::new(MemoryBroker::new());
        broker.push(
            "celery",
            &message("w", "t.block", json!([]), Msg::default()),
        );
        let gate = Arc::new(Semaphore::new(0));
        let mut exec = FakeExecutor::new(1, Box::new(|job| failed(job, "WorkerLostError")));
        exec.gate = Some(gate.clone());
        exec.options
            .insert("t.block".into(), late(|o| o.reject_on_worker_lost = true));
        let h = start(broker, exec);
        h.wait_state("w", TaskState::Started).await;
        // Stop first, so the requeued message isn't taken again.
        h.shutdown.cancel();
        gate.add_permits(1);
        h.handle.await.unwrap().unwrap();
        assert_eq!(h.broker.queue_len("celery"), 1, "requeued");
        assert_eq!(h.broker.unacked_count(), 0);
        assert!(
            h.backend.stored("w").is_none(),
            "no result for a requeued task"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn requeued_hard_timeout_still_stores_the_failure() {
        // Celery 5.7's Request.on_timeout: mark_as_failure, then reject(requeue).
        let broker = Arc::new(MemoryBroker::new());
        broker.push(
            "celery",
            &message("h", "t.block", json!([]), Msg::default()),
        );
        let gate = Arc::new(Semaphore::new(0));
        let mut exec = FakeExecutor::new(1, Box::new(|job| failed(job, "TimeLimitExceeded")));
        exec.gate = Some(gate.clone());
        exec.options
            .insert("t.block".into(), late(|o| o.acks_on_timeout = false));
        let h = start(broker, exec);
        h.wait_state("h", TaskState::Started).await;
        h.shutdown.cancel();
        gate.add_permits(1);
        h.handle.await.unwrap().unwrap();
        assert_eq!(h.broker.queue_len("celery"), 1, "requeued");
        let meta = h.backend.stored("h").expect("failure stored");
        assert_eq!(meta.result["exc_type"], json!("TimeLimitExceeded"));
    }

    #[tokio::test(start_paused = true)]
    async fn task_ignore_result_skips_store() {
        let broker = Arc::new(MemoryBroker::new());
        broker.push(
            "celery",
            &message("i", "t.add", json!([1, 2]), Msg::default()),
        );
        let mut exec = FakeExecutor::new(1, add_script());
        exec.options.insert(
            "t.add".into(),
            TaskOptions {
                ignore_result: true,
                ..TaskOptions::default()
            },
        );
        let h = start(broker, exec);
        h.wait_state("i", TaskState::Success).await;
        assert!(h.backend.stored("i").is_none());
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn store_errors_even_if_ignored_stores_failure() {
        let broker = Arc::new(MemoryBroker::new());
        broker.push("celery", &message("e", "t.boom", json!([]), Msg::default()));
        broker.push("celery", &message("s", "t.add", json!([1]), Msg::default()));
        let script: Script = Box::new(|job| {
            let state = if job.task == "t.boom" {
                OutcomeState::Failure
            } else {
                OutcomeState::Success
            };
            outcome(job, state, json!(1))
        });
        let mut exec = FakeExecutor::new(1, script);
        let opts = TaskOptions {
            ignore_result: true,
            store_errors_even_if_ignored: true,
            ..TaskOptions::default()
        };
        exec.options.insert("t.boom".into(), opts.clone());
        exec.options.insert("t.add".into(), opts);
        let h = start(broker, exec);
        h.wait_state("s", TaskState::Success).await;
        h.wait_state("e", TaskState::Failure).await;
        assert_eq!(h.backend.stored("e").unwrap().status, TaskState::Failure);
        assert!(h.backend.stored("s").is_none(), "successes stay ignored");
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn track_started_stores_started_meta() {
        let broker = Arc::new(MemoryBroker::new());
        broker.push(
            "celery",
            &message("t", "t.block", json!([]), Msg::default()),
        );
        let gate = Arc::new(Semaphore::new(0));
        let mut exec = FakeExecutor::new(1, add_script());
        exec.gate = Some(gate.clone());
        exec.options.insert(
            "t.block".into(),
            TaskOptions {
                track_started: true,
                ..TaskOptions::default()
            },
        );
        let h = start(broker, exec);
        h.wait_state("t", TaskState::Started).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let meta = h.backend.stored("t").expect("STARTED stored");
        assert_eq!(meta.status, TaskState::Started);
        assert_eq!(meta.result["hostname"], json!("burmese@test"));
        assert_eq!(meta.date_done, None);
        gate.add_permits(1);
        h.wait_state("t", TaskState::Success).await;
        assert_eq!(h.backend.stored("t").unwrap().status, TaskState::Success);
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn reject_and_ignore_settle() {
        let broker = Arc::new(MemoryBroker::new());
        for (id, task) in [("ig", "t.add"), ("rq", "t.block"), ("rn", "t.boom")] {
            broker.push("celery", &message(id, task, json!([]), Msg::default()));
        }
        let gate = Arc::new(Semaphore::new(0));
        let script: Script = Box::new(|job| {
            let state = match job.task.as_str() {
                "t.add" => OutcomeState::Ignored,
                "t.block" => OutcomeState::Rejected { requeue: true },
                _ => OutcomeState::Rejected { requeue: false },
            };
            outcome(job, state, Value::Null)
        });
        let mut exec = FakeExecutor::new(3, script);
        exec.gate = Some(gate.clone());
        for task in ["t.add", "t.block", "t.boom"] {
            exec.options.insert(task.into(), late(|_| {}));
        }
        let h = start(broker, exec);
        h.wait_state("rn", TaskState::Started).await;
        h.wait_state("rq", TaskState::Started).await;
        h.wait_state("ig", TaskState::Started).await;
        h.shutdown.cancel();
        gate.add_permits(3);
        h.handle.await.unwrap().unwrap();
        // Ignore: acked, nothing stored. Reject(requeue): back on the queue.
        assert!(h.backend.stored("ig").is_none());
        assert!(h.backend.stored("rq").is_none());
        assert_eq!(h.broker.queue_len("celery"), 1);
        assert_eq!(h.broker.unacked_count(), 0);
        // Reject(requeue=False): FAILURE stored and recorded.
        assert_eq!(h.backend.stored("rn").unwrap().status, TaskState::Failure);
        let r = h.store.get("rn").await.unwrap().unwrap();
        assert_eq!(r.state, TaskState::Failure);
    }

    fn rate_limited(rate: f64) -> TaskOptions {
        TaskOptions {
            rate_limit: Some(rate),
            ..TaskOptions::default()
        }
    }

    fn run_instants(exec: &FakeExecutor) -> Vec<Instant> {
        exec.runs.lock().unwrap().iter().map(|(_, t)| *t).collect()
    }

    #[tokio::test(start_paused = true)]
    async fn rate_limited_task_runs_spaced() {
        let broker = Arc::new(MemoryBroker::new());
        for id in ["r1", "r2", "r3"] {
            broker.push("celery", &message(id, "t.add", json!([1]), Msg::default()));
        }
        let mut exec = FakeExecutor::new(3, add_script());
        exec.options.insert("t.add".into(), rate_limited(1.0));
        let h = start(broker, exec);
        h.wait_state("r3", TaskState::Success).await;
        let runs = run_instants(&h.exec);
        assert_eq!(runs.len(), 3);
        for pair in runs.windows(2) {
            assert!(pair[1] - pair[0] >= Duration::from_millis(990), "{runs:?}");
        }
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn rate_limit_hold_is_bounded() {
        let broker = Arc::new(MemoryBroker::new());
        for i in 0..10 {
            let id = format!("b{i}");
            broker.push("celery", &message(&id, "t.add", json!([1]), Msg::default()));
        }
        let mut exec = FakeExecutor::new(2, add_script());
        exec.options.insert("t.add".into(), rate_limited(0.1));
        let mut cfg = cfg();
        cfg.sizing.concurrency = 2;
        let h = start_with(broker, exec, cfg);
        h.wait_state("b0", TaskState::Success).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(h.exec.run_count(), 1);
        assert_eq!(h.broker.unacked_count(), 2, "at most `concurrency` held");
        assert_eq!(h.broker.queue_len("celery"), 7);
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn rate_limited_message_expiring_while_held_is_revoked() {
        let broker = Arc::new(MemoryBroker::new());
        let expiring = || Msg {
            expires: Some(Utc::now() + chrono::Duration::seconds(2)),
            ..Msg::default()
        };
        broker.push("celery", &message("x1", "t.add", json!([1]), expiring()));
        broker.push("celery", &message("x2", "t.add", json!([1]), expiring()));
        let mut exec = FakeExecutor::new(2, add_script());
        exec.options.insert("t.add".into(), rate_limited(0.1));
        let h = start(broker, exec);
        // x2's token comes at 10 s, long after it expired at 2 s.
        tokio::time::sleep(Duration::from_secs(11)).await;
        h.wait_state("x2", TaskState::Revoked).await;
        assert_eq!(h.exec.run_count(), 1, "the expired message must not run");
        assert_eq!(h.backend.stored("x2").unwrap().status, TaskState::Revoked);
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn eta_message_respects_rate_limit() {
        let broker = Arc::new(MemoryBroker::new());
        broker.push(
            "celery",
            &message("now", "t.add", json!([1]), Msg::default()),
        );
        let eta = Msg {
            eta: Some(Utc::now() + chrono::Duration::seconds(1)),
            ..Msg::default()
        };
        broker.push("celery", &message("later", "t.add", json!([1]), eta));
        let mut exec = FakeExecutor::new(2, add_script());
        exec.options.insert("t.add".into(), rate_limited(0.5));
        let h = start(broker, exec);
        h.wait_state("later", TaskState::Success).await;
        let runs = run_instants(&h.exec);
        assert!(runs[1] - runs[0] >= Duration::from_millis(1990), "{runs:?}");
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn cold_restores_only_acks_late() {
        let broker = Arc::new(MemoryBroker::new());
        broker.push(
            "celery",
            &message("lt", "t.block", json!([]), Msg::default()),
        );
        broker.push("celery", &message("ea", "t.add", json!([]), Msg::default()));
        let gate = Arc::new(Semaphore::new(0));
        let mut exec = FakeExecutor::new(2, Box::new(|job| failed(job, "WorkerLostError")));
        exec.gate = Some(gate.clone());
        exec.options.insert("t.block".into(), late(|_| {}));
        let h = start(broker, exec);
        h.wait_state("lt", TaskState::Started).await;
        h.wait_state("ea", TaskState::Started).await;
        h.shutdown.cancel();
        h.consumer.cold();
        gate.add_permits(2);
        h.handle.await.unwrap().unwrap();
        assert_eq!(
            h.broker.queue_len("celery"),
            1,
            "the acks_late message is back"
        );
        assert_eq!(h.broker.unacked_count(), 0);
        assert!(h.backend.stored("lt").is_none());
        let ea = h.backend.stored("ea").unwrap();
        assert_eq!(ea.result["exc_type"], json!("WorkerLostError"));
    }

    #[tokio::test(start_paused = true)]
    async fn backpressure_takes_no_extra_messages() {
        let broker = Arc::new(MemoryBroker::new());
        for id in ["j1", "j2", "j3"] {
            broker.push("celery", &message(id, "t.block", json!([]), Msg::default()));
        }
        let gate = Arc::new(Semaphore::new(0));
        let mut exec = FakeExecutor::new(1, add_script());
        exec.gate = Some(gate.clone());
        let h = start(broker, exec);
        h.wait_state("j1", TaskState::Started).await;
        // Plenty of (virtual) time for an eager consumer to over-fetch.
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(h.broker.queue_len("celery"), 2);
        assert_eq!(h.broker.unacked_count(), 0);
        assert_eq!(h.exec.run_count(), 1);
        gate.add_permits(3);
        h.wait_state("j3", TaskState::Success).await;
        assert_eq!(h.exec.run_count(), 3);
        assert_eq!(h.broker.queue_len("celery"), 0);
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_waits_for_running_jobs() {
        let broker = Arc::new(MemoryBroker::new());
        broker.push(
            "celery",
            &message("k", "t.block", json!([]), Msg::default()),
        );
        let gate = Arc::new(Semaphore::new(0));
        let mut exec = FakeExecutor::new(1, add_script());
        exec.gate = Some(gate.clone());
        let h = start(broker, exec);
        h.wait_state("k", TaskState::Started).await;
        h.shutdown.cancel();
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(!h.handle.is_finished(), "returned with a job running");
        gate.add_permits(1);
        h.handle.await.unwrap().unwrap();
        assert_eq!(h.backend.stored("k").unwrap().status, TaskState::Success);
    }

    /// Fails the first `fail_receives` receives and every sweep; counts sweeps.
    struct FlakyBroker {
        inner: MemoryBroker,
        fail_receives: Mutex<usize>,
        sweeps: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Broker for FlakyBroker {
        async fn receive(
            &self,
            queues: &[String],
            timeout: Duration,
        ) -> Result<Option<Delivery>, burmese_core::traits::BrokerError> {
            let failing = {
                let mut n = self.fail_receives.lock().unwrap();
                let failing = *n > 0;
                *n = n.saturating_sub(1);
                failing
            };
            if failing {
                return Err(burmese_core::traits::BrokerError::Message("down".into()));
            }
            self.inner.receive(queues, timeout).await
        }
        async fn ack(&self, tag: &DeliveryTag) -> Result<(), burmese_core::traits::BrokerError> {
            self.inner.ack(tag).await
        }
        async fn restore(
            &self,
            tag: &DeliveryTag,
        ) -> Result<(), burmese_core::traits::BrokerError> {
            self.inner.restore(tag).await
        }
        async fn requeue(
            &self,
            tag: &DeliveryTag,
        ) -> Result<(), burmese_core::traits::BrokerError> {
            self.inner.requeue(tag).await
        }
        async fn restore_visible(&self) -> Result<usize, burmese_core::traits::BrokerError> {
            self.sweeps
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(burmese_core::traits::BrokerError::Message(
                "sweep failed".into(),
            ))
        }
    }

    /// A broker whose restores never finish (a wedged Redis at shutdown).
    struct HangingRestoreBroker(MemoryBroker);

    #[async_trait::async_trait]
    impl Broker for HangingRestoreBroker {
        async fn receive(
            &self,
            queues: &[String],
            timeout: Duration,
        ) -> Result<Option<Delivery>, burmese_core::traits::BrokerError> {
            self.0.receive(queues, timeout).await
        }
        async fn ack(&self, tag: &DeliveryTag) -> Result<(), burmese_core::traits::BrokerError> {
            self.0.ack(tag).await
        }
        async fn restore(&self, _: &DeliveryTag) -> Result<(), burmese_core::traits::BrokerError> {
            std::future::pending().await
        }
        async fn requeue(&self, _: &DeliveryTag) -> Result<(), burmese_core::traits::BrokerError> {
            std::future::pending().await
        }
        async fn restore_visible(&self) -> Result<usize, burmese_core::traits::BrokerError> {
            Ok(0)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_restores_are_bounded_overall() {
        let broker = Arc::new(HangingRestoreBroker(MemoryBroker::new()));
        let m = || Msg {
            eta: Some(Utc::now() + chrono::Duration::hours(1)),
            ..Msg::default()
        };
        for i in 0..10 {
            broker.0.push(
                "celery",
                &message(&format!("h{i}"), "t.add", json!([1, 2]), m()),
            );
        }
        let store = Arc::new(MemoryStateStore::new());
        let consumer = Arc::new(Consumer::new(
            broker.clone(),
            Arc::new(MemoryBackend::new()),
            store.clone(),
            Arc::new(ArcExec(Arc::new(FakeExecutor::new(1, add_script())))),
            &cfg(),
        ));
        let token = CancellationToken::new();
        let c = consumer.clone();
        let t = token.clone();
        let handle = tokio::spawn(async move { c.run(t).await });
        for _ in 0..1000 {
            if broker.0.unacked_count() == 10 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(broker.0.unacked_count(), 10);
        let stopped_at = Instant::now();
        token.cancel();
        handle.await.unwrap().unwrap();
        // 10 hanging restores at 5 s each would take 50 s; the overall bound is 30 s.
        let took = stopped_at.elapsed();
        assert!(took >= SHUTDOWN_RESTORE_DEADLINE, "{took:?}");
        assert!(
            took < SHUTDOWN_RESTORE_DEADLINE + Duration::from_secs(5),
            "{took:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn broker_errors_back_off_and_sweep_errors_continue() {
        let broker = Arc::new(FlakyBroker {
            inner: MemoryBroker::new(),
            fail_receives: Mutex::new(2),
            sweeps: 0.into(),
        });
        broker.inner.push(
            "celery",
            &message("m", "t.add", json!([2, 3]), Msg::default()),
        );
        let backend = Arc::new(MemoryBackend::new());
        let store = Arc::new(MemoryStateStore::new());
        let exec = Arc::new(FakeExecutor::new(1, add_script()));
        let consumer = Consumer::new(
            broker.clone(),
            backend.clone(),
            store.clone(),
            Arc::new(ArcExec(exec)),
            &cfg(),
        );
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        let t0 = Instant::now();
        let handle = tokio::spawn(async move { consumer.run(token).await });
        let mut done = false;
        for _ in 0..1000 {
            if store
                .get("m")
                .await
                .unwrap()
                .is_some_and(|r| r.state == TaskState::Success)
            {
                done = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(done, "task never succeeded after broker errors");
        // Two failed receives, each followed by a 1s backoff.
        assert!(t0.elapsed() >= Duration::from_secs(2), "{:?}", t0.elapsed());
        // Sweeps run every restore_interval (10s) and survive their errors.
        tokio::time::sleep(Duration::from_secs(25)).await;
        assert_eq!(broker.sweeps.load(std::sync::atomic::Ordering::SeqCst), 2);
        shutdown.cancel();
        handle.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_timeout_returns_without_cancelling_jobs() {
        let broker = Arc::new(MemoryBroker::new());
        broker.push(
            "celery",
            &message("n", "t.block", json!([]), Msg::default()),
        );
        let gate = Arc::new(Semaphore::new(0));
        let mut exec = FakeExecutor::new(1, add_script());
        exec.gate = Some(gate.clone());
        let mut c = cfg();
        c.shutdown_timeout = Some(Duration::from_secs(1));
        let mut h = start_with(broker, exec, c);
        h.wait_state("n", TaskState::Started).await;
        let t0 = Instant::now();
        h.shutdown.cancel();
        (&mut h.handle).await.unwrap().unwrap();
        assert!(t0.elapsed() >= Duration::from_secs(1));
        assert!(h.backend.stored("n").is_none());
        // The caller (after killing the pool) awaits the leftover jobs, which
        // still store their results.
        gate.add_permits(1);
        assert_eq!(h.consumer.drain_detached(Duration::from_secs(5)).await, 0);
        assert_eq!(h.backend.stored("n").unwrap().status, TaskState::Success);
        assert_eq!(h.record("n").await.unwrap().state, TaskState::Success);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_timeout_restores_acks_late_jobs_killed_after_it() {
        // Jobs left at the shutdown timeout are killed next: an acks_late one
        // must get its message back, as at a cold shutdown.
        let broker = Arc::new(MemoryBroker::new());
        broker.push(
            "celery",
            &message("q", "t.block", json!([]), Msg::default()),
        );
        let gate = Arc::new(Semaphore::new(0));
        let mut exec = FakeExecutor::new(1, Box::new(|job| failed(job, "WorkerLostError")));
        exec.gate = Some(gate.clone());
        exec.options.insert("t.block".into(), late(|_| {}));
        let mut c = cfg();
        c.shutdown_timeout = Some(Duration::from_secs(1));
        let mut h = start_with(broker, exec, c);
        h.wait_state("q", TaskState::Started).await;
        h.shutdown.cancel();
        (&mut h.handle).await.unwrap().unwrap();
        gate.add_permits(1); // the pool kill resolves it as WorkerLostError
        assert_eq!(h.consumer.drain_detached(Duration::from_secs(5)).await, 0);
        assert_eq!(h.broker.queue_len("celery"), 1, "restored");
        assert!(h.backend.stored("q").is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn drain_detached_is_bounded() {
        let broker = Arc::new(MemoryBroker::new());
        broker.push(
            "celery",
            &message("o", "t.block", json!([]), Msg::default()),
        );
        let gate = Arc::new(Semaphore::new(0));
        let mut exec = FakeExecutor::new(1, add_script());
        exec.gate = Some(gate.clone());
        let mut c = cfg();
        c.shutdown_timeout = Some(Duration::from_secs(1));
        let mut h = start_with(broker, exec, c);
        h.wait_state("o", TaskState::Started).await;
        h.shutdown.cancel();
        (&mut h.handle).await.unwrap().unwrap();
        let t0 = Instant::now();
        assert_eq!(h.consumer.drain_detached(Duration::from_secs(2)).await, 1);
        assert!(t0.elapsed() >= Duration::from_secs(2));
        // Nothing left to wait for afterwards.
        assert_eq!(h.consumer.drain_detached(Duration::from_secs(2)).await, 0);
    }

    /// Silences the panic hook for the deliberate test panic only.
    fn quiet_test_panics() {
        static ONCE: std::sync::Once = std::sync::Once::new();
        ONCE.call_once(|| {
            let prev = std::panic::take_hook();
            std::panic::set_hook(Box::new(move |info| {
                let msg = info
                    .payload()
                    .downcast_ref::<&str>()
                    .copied()
                    .unwrap_or_default();
                if !msg.contains("deliberate test panic") {
                    prev(info);
                }
            }));
        });
    }

    #[tokio::test(start_paused = true)]
    async fn panicking_job_stores_worker_lost_failure() {
        quiet_test_panics();
        let broker = Arc::new(MemoryBroker::new());
        broker.push("celery", &message("p", "t.boom", json!([]), Msg::default()));
        broker.push(
            "celery",
            &message("q", "t.add", json!([1, 1]), Msg::default()),
        );
        let script: Script = Box::new(|job| {
            if job.id == "p" {
                panic!("deliberate test panic");
            }
            outcome(job, OutcomeState::Success, json!(2))
        });
        let h = start(broker, FakeExecutor::new(1, script));
        h.wait_state("p", TaskState::Failure).await;
        let meta = h.backend.stored("p").unwrap();
        assert_eq!(meta.result["exc_type"], json!("WorkerLostError"));
        assert_eq!(meta.result["exc_module"], json!("billiard.exceptions"));
        let text = meta.result["exc_message"][0].as_str().unwrap().to_string();
        assert!(text.contains("deliberate test panic"), "{text}");
        let r = h.record("p").await.unwrap();
        assert_eq!(r.exception.unwrap().exc_type, "WorkerLostError");
        // The consumer keeps going.
        h.wait_state("q", TaskState::Success).await;
        h.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn retry_after_republished_copy_received_counts_once() {
        let broker = Arc::new(MemoryBroker::new());
        broker.push(
            "celery",
            &message("r", "t.retry", json!([]), Msg::default()),
        );
        let gate = Arc::new(Semaphore::new(0));
        let script: Script = Box::new(|job| outcome(job, OutcomeState::Retry, Value::Null));
        let mut exec = FakeExecutor::new(1, script);
        exec.gate = Some(gate.clone());
        let h = start(broker, exec);
        h.wait_state("r", TaskState::Started).await;
        // The retry copy (retries=1) is received before this attempt's Retried.
        h.store
            .record(&TaskEvent {
                retries: Some(1),
                ..event(&parsed("r"), TaskEventKind::Received)
            })
            .await
            .unwrap();
        gate.add_permits(1);
        // Its RETRY result is stored, then its Retried recorded: a late one,
        // which only counts the retry and leaves the newer attempt's state.
        for _ in 0..1000 {
            if h.backend.stored("r").is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(h.backend.stored("r").unwrap().status, TaskState::Retry);
        let store = h.store.clone();
        h.stop().await; // waits for the job's finish, which records Retried
        let r = store.get("r").await.unwrap().unwrap();
        assert_eq!((r.state, r.retries), (TaskState::Received, 1));
    }

    fn parsed(id: &str) -> TaskMessage {
        let raw = message(id, "t.retry", json!([]), Msg::default());
        burmese_core::protocol::parse_envelope(&raw).unwrap().1
    }

    #[test]
    fn record_traceback_keeps_the_end() {
        assert_eq!(record_traceback("short"), "short");
        let long = format!("é{}ValueError: boom", "x".repeat(TRACEBACK_MAX_CHARS));
        let kept = record_traceback(&long);
        assert!(kept.starts_with('…') && kept.ends_with("ValueError: boom"));
        assert_eq!(kept.chars().count(), TRACEBACK_MAX_CHARS + 1);
    }

    #[test]
    fn build_job_has_the_runner_request_shape() {
        let raw = message("x", "t.add", json!([2, 3]), Msg::default());
        let (envelope, message) = burmese_core::protocol::parse_envelope(&raw).unwrap();
        let d = Delivery {
            tag: DeliveryTag("tag-x".into()),
            queue: "celery".into(),
            envelope,
            message,
        };
        let job = build_job(&d, "burmese@test", &TaskOptions::default());
        assert_eq!((job.id.as_str(), job.task.as_str()), ("x", "t.add"));
        assert_eq!(job.args, vec![json!(2), json!(3)]);
        let req = job.request.as_object().unwrap();
        // Every key of tests/test_child_runner.py's job() request.
        for key in [
            "id",
            "task",
            "root_id",
            "parent_id",
            "group",
            "retries",
            "eta",
            "expires",
            "timelimit",
            "origin",
            "delivery_info",
            "reply_to",
            "correlation_id",
            "hostname",
            "callbacks",
            "errbacks",
            "chain",
            "chord",
        ] {
            assert!(req.contains_key(key), "missing {key}");
        }
        assert_eq!(req["id"], json!("x"));
        assert_eq!(req["root_id"], json!("x"));
        assert_eq!(req["retries"], json!(0));
        assert_eq!(req["hostname"], json!("burmese@test"));
        assert_eq!(req["reply_to"], json!("reply-1"));
        assert_eq!(req["correlation_id"], json!("x"));
        assert_eq!(
            req["delivery_info"],
            json!({"exchange": "", "routing_key": "celery", "priority": 0, "redelivered": false})
        );
        assert_eq!(req["callbacks"], Value::Null);
    }

    #[test]
    fn repr_fallback_truncates_on_char_boundary() {
        let args = vec![json!("é".repeat(300))];
        let r = truncated_json(&Value::Array(args));
        assert_eq!(r.chars().count(), 200);
    }
}
