//! Running a worker: connect, start the pool, consume, and shut down on signals.
//!
//! Shutdown, as Celery's worker does it:
//!
//! - **First SIGINT/SIGTERM (warm):** the consumer stops receiving, puts
//!   ETA-held messages back on their queues and waits for running jobs (up to
//!   `shutdown_timeout`; unlimited by default). Jobs it gave up on are resolved
//!   by killing the pool and stored as `WorkerLostError`. Then the pool is shut
//!   down (bounded; it falls back to a kill) and [`run`] returns `Ok`.
//! - **Second signal, or SIGQUIT at any time (cold):** the zygote and workers
//!   are killed at once. Jobs in flight resolve as `WorkerLostError` and are
//!   stored, except `acks_late` ones, whose messages are restored to their
//!   queues (as Celery 5.5+'s cold shutdown leaves them unacked for redelivery). [`run`] returns
//!   [`WorkerError::ColdShutdown`]. A second signal after every task is done
//!   (while the idle pool is stopping) just kills the pool; `run` returns `Ok`.
//!
//! The consumer's `run` future is never dropped early (that would lose the
//! outcomes of running jobs); it is always awaited to completion.
use crate::config::{StartMethod, WorkerConfig};
use crate::consumer::Consumer;
use crate::error::WorkerError;
use crate::pool::{Executor, ProcessPool};
use crate::sizing::MemoryLimit;
use burmese_core::disabled::DisabledBackend;
use burmese_core::traits::{Broker, ResultBackend, TaskStateStore, WorkerInfo, WorkerRegistry};
use burmese_redis::{RedisBroker, RedisResultBackend, RedisStateStore};
use std::sync::Arc;
use std::time::Duration;
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio_util::sync::CancellationToken;

/// How long to wait for jobs that outlived `shutdown_timeout` to be stored
/// after the pool is killed.
const DRAIN_AFTER_KILL: Duration = Duration::from_secs(10);
/// Bound on the pool's own warm shutdown (it kills what's left after this).
const POOL_SHUTDOWN: Duration = Duration::from_secs(30);
/// Outer bound on the pool shutdown; past it the pool is killed outright.
const POOL_SHUTDOWN_HARD: Duration = Duration::from_secs(45);
/// How long the runtime waits for stray tasks once `run` is done.
const RUNTIME_SHUTDOWN: Duration = Duration::from_secs(5);
/// How often the worker refreshes its registry record, and how long the record
/// outlives a worker that stopped refreshing it (killed, or cut off).
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
const HEARTBEAT_TTL: Duration = Duration::from_secs(60);
/// Bound on removing the registry record at shutdown.
const DEREGISTER_TIMEOUT: Duration = Duration::from_secs(5);

/// Runs a worker until it is told to stop by SIGINT/SIGTERM.
pub fn run(cfg: WorkerConfig) -> Result<(), WorkerError> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("burmese-worker")
        .build()
        .map_err(|e| WorkerError::Other(format!("could not start the tokio runtime: {e}")))?;
    let result = rt.block_on(run_async(cfg));
    rt.shutdown_timeout(RUNTIME_SHUTDOWN);
    result
}

/// SIGINT, SIGTERM and SIGQUIT, received as one stream.
struct Signals {
    int: Signal,
    term: Signal,
    quit: Signal,
}

impl Signals {
    fn new() -> Result<Self, WorkerError> {
        let listen = |kind| {
            signal(kind)
                .map_err(|e| WorkerError::Other(format!("could not install signal handlers: {e}")))
        };
        Ok(Self {
            int: listen(SignalKind::interrupt())?,
            term: listen(SignalKind::terminate())?,
            quit: listen(SignalKind::quit())?,
        })
    }

    /// The name of the next signal received.
    async fn recv(&mut self) -> &'static str {
        tokio::select! {
            _ = self.int.recv() => "SIGINT",
            _ = self.term.recv() => "SIGTERM",
            _ = self.quit.recv() => "SIGQUIT",
        }
    }
}

struct Started {
    broker: Arc<dyn Broker>,
    backend: Arc<dyn ResultBackend>,
    store: Arc<dyn TaskStateStore>,
    registry: Arc<dyn WorkerRegistry>,
    pool: Arc<ProcessPool>,
}

/// kombu's `ensure_connection` intervals: 2 s, then 2 s more per attempt, up to 30 s.
pub fn retry_interval(attempt: u32) -> Duration {
    Duration::from_secs(u64::from(attempt.max(1)).saturating_mul(2).min(30))
}

/// Connects the broker, retrying (Celery's `broker_connection_retry_on_startup`
/// and `broker_connection_max_retries`). Cancelled with the future, so a
/// signal still stops a worker that is waiting for Redis.
async fn connect_broker(cfg: &WorkerConfig) -> Result<RedisBroker, WorkerError> {
    let mut attempt = 0u32;
    loop {
        // Probe first: a single attempt, so each retry here is one attempt.
        let connected = match RedisBroker::probe(&cfg.redis).await {
            Ok(()) => RedisBroker::connect(cfg.redis.clone()).await,
            Err(e) => Err(e),
        };
        let e = match connected {
            Ok(b) => return Ok(b),
            Err(e) => e,
        };
        let give_up = !cfg.connection_retry_on_startup
            || cfg.connection_max_retries.is_some_and(|max| attempt >= max);
        if give_up {
            return Err(WorkerError::Other(format!(
                "could not connect to the broker: {e}"
            )));
        }
        attempt += 1;
        let delay = retry_interval(attempt);
        let of = cfg
            .connection_max_retries
            .map_or_else(String::new, |max| format!(" ({attempt}/{max})"));
        tracing::error!(
            "cannot connect to the broker: {e}. Trying again in {:.2} seconds...{of}",
            delay.as_secs_f64()
        );
        tokio::time::sleep(delay).await;
    }
}

async fn start(cfg: &WorkerConfig) -> Result<Started, WorkerError> {
    let broker = connect_broker(cfg).await?;
    let backend: Arc<dyn ResultBackend> = match cfg.result_backend_config() {
        Some(backend_cfg) => Arc::new(RedisResultBackend::connect(backend_cfg).await.map_err(
            |e| WorkerError::Other(format!("could not connect to the result backend: {e}")),
        )?),
        None => {
            tracing::warn!("no result_backend configured; task results will not be stored");
            Arc::new(DisabledBackend)
        }
    };
    let store = RedisStateStore::connect(cfg.redis.clone())
        .await
        .map_err(|e| WorkerError::Other(format!("could not connect to the broker: {e}")))?;
    let store = Arc::new(store);
    let pool = ProcessPool::start(cfg).await?;
    Ok(Started {
        broker: Arc::new(broker),
        backend,
        store: store.clone(),
        registry: store,
        pool: Arc::new(pool),
    })
}

/// Log target that is always enabled (see `burmese-py`'s logging setup), so
/// the banner and the readiness line show at any `-l` level.
pub const BANNER_TARGET: &str = "burmese::banner";

/// Registered tasks, not counting Celery's built-in `celery.*` tasks.
pub fn user_task_count<'a>(names: impl IntoIterator<Item = &'a String>) -> usize {
    names
        .into_iter()
        .filter(|n| !n.starts_with("celery."))
        .count()
}

/// The startup banner, one line per item.
pub fn banner(cfg: &WorkerConfig, memory_limit: MemoryLimit, tasks: usize) -> Vec<String> {
    let s = &cfg.sizing;
    let start = match cfg.start_method {
        StartMethod::Fork => "fork",
        StartMethod::Spawn => "spawn",
    };
    vec![
        format!("burmese {} worker", env!("CARGO_PKG_VERSION")),
        format!("  hostname:     {}", cfg.hostname),
        format!("  app:          {}", cfg.app),
        format!("  queues:       {}", cfg.queues.join(", ")),
        format!(
            "  concurrency:  {} × {} (processes × threads), {} concurrent tasks",
            s.processes, s.threads, s.concurrency
        ),
        format!("  memory limit: {}", memory_limit.describe()),
        format!("  start method: {start}"),
        format!("  tasks:        {tasks} registered"),
    ]
}

/// A shutdown signal: the first is warm (stop consuming, let running jobs
/// finish), the second, or any SIGQUIT, is cold (kill the pool). Later ones
/// change nothing.
fn on_signal(
    name: &str,
    token: &CancellationToken,
    pool: &ProcessPool,
    consumer: &Consumer,
    cold: &mut bool,
) {
    if name == "SIGQUIT" && !*cold {
        tracing::warn!("SIGQUIT received: cold shutdown; killing worker processes");
        token.cancel();
        *cold = true;
        consumer.cold();
        pool.kill();
    } else if !token.is_cancelled() {
        tracing::info!(
            "{name} received: warm shutdown; waiting for running tasks \
             (send it again to abort them)"
        );
        token.cancel();
    } else if !*cold {
        tracing::warn!("{name} received again: cold shutdown; killing worker processes");
        *cold = true;
        consumer.cold();
        pool.kill();
    }
}

/// Refresh `info` in the registry every [`HEARTBEAT_INTERVAL`] until `stop`,
/// then remove it. Registry errors are logged, never fatal.
async fn heartbeat(
    registry: Arc<dyn WorkerRegistry>,
    mut info: WorkerInfo,
    stop: CancellationToken,
) {
    loop {
        info.last_seen = chrono::Utc::now();
        if let Err(e) = registry.heartbeat(&info, HEARTBEAT_TTL).await {
            tracing::warn!("worker heartbeat not recorded: {e}");
        }
        tokio::select! {
            _ = stop.cancelled() => break,
            _ = tokio::time::sleep(HEARTBEAT_INTERVAL) => {}
        }
    }
    match tokio::time::timeout(DEREGISTER_TIMEOUT, registry.deregister(&info.hostname)).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => tracing::warn!("worker record not removed: {e}"),
        Err(_) => tracing::warn!("worker record not removed: timed out"),
    }
}

fn worker_info(cfg: &WorkerConfig) -> WorkerInfo {
    let now = chrono::Utc::now();
    WorkerInfo {
        hostname: cfg.hostname.clone(),
        // The CLI re-execs into the supervisor, so this is the pid the user started.
        pid: std::process::id(),
        concurrency: cfg.sizing.concurrency,
        processes: cfg.sizing.processes,
        threads: cfg.sizing.threads,
        queues: cfg.queues.clone(),
        started_at: now,
        last_seen: now,
    }
}

async fn run_async(cfg: WorkerConfig) -> Result<(), WorkerError> {
    // Installed first, so a signal at any point from here on is ours.
    let mut signals = Signals::new()?;

    let started = tokio::select! {
        r = start(&cfg) => r?,
        name = signals.recv() => {
            // Dropping the half-started pool kills whatever it started.
            tracing::warn!("{name} received while starting; exiting");
            return Ok(());
        }
    };
    let Started {
        broker,
        backend,
        store,
        registry,
        pool,
    } = started;

    let tasks = user_task_count(pool.registered());
    for line in banner(&cfg, pool.memory_limit(), tasks) {
        tracing::info!(target: BANNER_TARGET, "{line}");
    }

    let token = CancellationToken::new();
    // Its own token: the worker stays listed while it drains after a signal.
    let hb_stop = CancellationToken::new();
    let hb = tokio::spawn(heartbeat(registry, worker_info(&cfg), hb_stop.clone()));
    let stop_heartbeat = async move {
        hb_stop.cancel();
        let _ = hb.await;
    };
    let executor: Arc<dyn Executor> = pool.clone();
    let consumer = Consumer::new(broker, backend, store, executor, &cfg);
    let mut cold = false;
    tracing::info!(target: BANNER_TARGET, "{} ready.", cfg.hostname);
    {
        let run = consumer.run(token.clone());
        tokio::pin!(run);
        let result = loop {
            tokio::select! {
                r = &mut run => break r,
                name = signals.recv() => on_signal(name, &token, &pool, &consumer, &mut cold),
            }
        };
        if let Err(e) = result {
            stop_heartbeat.await;
            return Err(e);
        }
    }

    // Jobs that outlived `shutdown_timeout` (or every job, after a cold kill):
    // killing the pool resolves them as WorkerLostError; wait for them to be stored.
    if cold || consumer.detached_count() > 0 {
        if !cold {
            tracing::warn!("tasks still running at the shutdown timeout; killing them");
            pool.kill();
        }
        consumer.drain_detached(DRAIN_AFTER_KILL).await;
    }

    if !cold {
        tracing::info!("no tasks running; stopping worker processes");
        let shutdown = tokio::time::timeout(POOL_SHUTDOWN_HARD, pool.shutdown(Some(POOL_SHUTDOWN)));
        tokio::select! {
            r = shutdown => {
                if r.is_err() {
                    tracing::warn!("worker processes did not stop in time; killing them");
                    pool.kill();
                }
            }
            name = signals.recv() => {
                // Every task is done by now: nothing is lost by killing.
                tracing::warn!(
                    "{name} received again: no tasks running; killing the idle worker processes"
                );
                pool.kill();
            }
        }
    }

    stop_heartbeat.await;
    if cold {
        tracing::warn!(target: BANNER_TARGET, "{} stopped (cold shutdown)", cfg.hostname);
        Err(WorkerError::ColdShutdown)
    } else {
        tracing::info!(target: BANNER_TARGET, "{} stopped.", cfg.hostname);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sizing::Sizing;

    #[test]
    fn banner_lists_sizing_memory_and_tasks() {
        let mut cfg = WorkerConfig::new("proj", "/usr/bin/python3");
        cfg.hostname = "burmese@box".into();
        cfg.queues = vec!["celery".into(), "low".into()];
        cfg.sizing = Sizing {
            processes: 2,
            threads: 3,
            concurrency: 5,
        };
        let text = banner(&cfg, MemoryLimit::None, 14).join("\n");
        assert!(text.contains("burmese@box"), "{text}");
        assert!(text.contains("celery, low"), "{text}");
        assert!(text.contains("2 × 3"), "{text}");
        assert!(text.contains("5 concurrent tasks"), "{text}");
        assert!(text.contains("memory limit: none"), "{text}");
        assert!(text.contains("start method: fork"), "{text}");
        assert!(text.contains("14 registered"), "{text}");

        cfg.start_method = StartMethod::Spawn;
        let text = banner(&cfg, MemoryLimit::Explicit(204_800), 1).join("\n");
        assert!(text.contains("204800 KiB per process"), "{text}");
        let off = MemoryLimit::Disabled {
            derived: 100,
            baseline: 200,
        };
        let text = banner(&cfg, off, 1).join("\n");
        assert!(text.contains("memory limit: off"), "{text}");
        assert!(text.contains("start method: spawn"), "{text}");
    }

    #[test]
    fn retry_interval_like_kombu() {
        let secs: Vec<u64> = [1, 2, 3, 15, 16, 1000]
            .map(|n| retry_interval(n).as_secs())
            .into();
        assert_eq!(secs, [2, 4, 6, 30, 30, 30]);
    }

    #[test]
    fn user_task_count_skips_celery_builtins() {
        let names: Vec<String> = [
            "celery.chord_unlock",
            "celery.backend_cleanup",
            "proj.add",
            "x",
        ]
        .map(String::from)
        .into();
        assert_eq!(user_task_count(&names), 2);
    }
}
