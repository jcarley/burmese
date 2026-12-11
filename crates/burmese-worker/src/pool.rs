//! The process pool: M worker processes × N threads, forked from one zygote.
//!
//! The supervisor listens on a Unix socket (see [`crate::ipc`]). The zygote and
//! every worker connect to it; the first frame says which is which. The tokio
//! supervisor never forks: the zygote does, on a `fork` frame.
//!
//! Lifecycle of one worker slot (`worker_id`), tracked in [`Phase`]:
//! `Gone` → `fork` sent (`Launching`) → `hello` (`Running`) → socket EOF
//! (`Exiting`) → exit status known, or 1s passed (`Gone`) → re-launched.
//!
//! A worker is drained (no new jobs, a `drain` frame, finishes in-flight jobs,
//! exits 0) when a `done` frame shows its peak RSS over the memory limit, when
//! it reached `max_tasks_per_child`, or when it asks to be (`"drain": true`).
//! A worker whose socket closes with jobs in flight crashed: each of those jobs
//! fails with Celery's `WorkerLostError`.
use crate::config::{StartMethod, WorkerConfig};
use crate::ipc::{FrameReader, Inbound, Outbound, parse_outcome};
use crate::options::TaskOptions;
use crate::sizing::{MemoryLimit, self_rss_kib, system_memory_max};
use async_trait::async_trait;
use burmese_core::result::ExceptionInfo;
use serde::Serialize;
use serde_json::{Map, Value};
use std::cmp::Reverse;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{UnixListener, UnixStream};
use tokio::process::{Child, Command};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// How long a closed worker socket waits for the worker's exit status.
const EXIT_STATUS_WAIT: Duration = Duration::from_secs(1);
/// Lines of child stderr kept for start-up error messages.
const TAIL_LINES: usize = 40;
/// Longest piece of child output forwarded as one log line.
const MAX_LINE: usize = 64 * 1024;
/// Log target of forwarded child stdout/stderr (kept on at every `-l`).
pub const CHILD_TARGET: &str = "burmese::child";
/// Appended to a piece of a line longer than [`MAX_LINE`]; the rest follows.
const SPLIT_MARKER: &str = " [line continues]";

/// One task execution request (the Task 10 job shape).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Job {
    pub id: String,
    pub task: String,
    pub args: Vec<Value>,
    pub kwargs: Map<String, Value>,
    /// The Celery request context (`self.request`).
    pub request: Value,
    /// Hard time limit (seconds): the supervisor kills the worker process.
    pub time_limit: Option<f64>,
    /// Soft time limit (seconds): the child raises `SoftTimeLimitExceeded`.
    pub soft_time_limit: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutcomeState {
    Success,
    Failure,
    Retry,
    /// The task raised `Ignore`: ack, store nothing.
    Ignored,
    /// The task raised `Reject`.
    Rejected {
        requeue: bool,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct Outcome {
    pub id: String,
    pub state: OutcomeState,
    pub result: Value,
    pub exception: Option<ExceptionInfo>,
    pub traceback: Option<String>,
}

impl Outcome {
    /// Celery's outcome for a job whose worker process died under it.
    pub fn worker_lost(id: String, status: ExitStatus) -> Self {
        Self::failure(
            id,
            ExceptionInfo {
                exc_type: "WorkerLostError".into(),
                exc_message: vec![Value::String(format!(
                    "Worker exited prematurely: {status}."
                ))],
                exc_module: "billiard.exceptions".into(),
            },
        )
    }

    /// Celery's outcome for a job killed at its hard time limit.
    pub fn time_limit_exceeded(id: String, hard: f64) -> Self {
        Self::failure(
            id,
            ExceptionInfo {
                exc_type: "TimeLimitExceeded".into(),
                exc_message: vec![Value::from(hard)],
                exc_module: "billiard.exceptions".into(),
            },
        )
    }

    fn failure(id: String, exc: ExceptionInfo) -> Self {
        Self {
            id,
            state: OutcomeState::Failure,
            result: Value::Null,
            exception: Some(exc),
            traceback: None,
        }
    }
}

/// How a child process ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitStatus {
    Code(i32),
    Signal(i32),
    Unknown,
}

impl ExitStatus {
    fn from_frame(exitcode: Option<i32>, signal: Option<i32>) -> Self {
        match (exitcode, signal) {
            (_, Some(sig)) => Self::Signal(sig),
            (Some(code), None) => Self::Code(code),
            (None, None) => Self::Unknown,
        }
    }

    fn from_std(s: std::process::ExitStatus) -> Self {
        match (s.code(), s.signal()) {
            (Some(code), _) => Self::Code(code),
            (None, Some(sig)) => Self::Signal(sig),
            (None, None) => Self::Unknown,
        }
    }
}

/// billiard's `human_status`: `exitcode 1`, `signal 9 (SIGKILL)`.
impl fmt::Display for ExitStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Code(code) => write!(f, "exitcode {code}"),
            Self::Signal(sig) => match signal_name(*sig) {
                Some(name) => write!(f, "signal {sig} ({name})"),
                None => write!(f, "signal {sig}"),
            },
            Self::Unknown => write!(f, "exitcode unknown"),
        }
    }
}

fn signal_name(sig: i32) -> Option<&'static str> {
    [
        (libc::SIGHUP, "SIGHUP"),
        (libc::SIGINT, "SIGINT"),
        (libc::SIGQUIT, "SIGQUIT"),
        (libc::SIGILL, "SIGILL"),
        (libc::SIGTRAP, "SIGTRAP"),
        (libc::SIGABRT, "SIGABRT"),
        (libc::SIGBUS, "SIGBUS"),
        (libc::SIGFPE, "SIGFPE"),
        (libc::SIGKILL, "SIGKILL"),
        (libc::SIGUSR1, "SIGUSR1"),
        (libc::SIGSEGV, "SIGSEGV"),
        (libc::SIGUSR2, "SIGUSR2"),
        (libc::SIGPIPE, "SIGPIPE"),
        (libc::SIGALRM, "SIGALRM"),
        (libc::SIGTERM, "SIGTERM"),
        (libc::SIGXCPU, "SIGXCPU"),
        (libc::SIGXFSZ, "SIGXFSZ"),
    ]
    .iter()
    .find(|(n, _)| *n == sig)
    .map(|(_, name)| *name)
}

#[derive(Debug, thiserror::Error)]
pub enum PoolError {
    #[error("worker pool I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// The zygote (or first spawned worker) died before it was ready.
    #[error("{0}")]
    Start(String),
}

/// A snapshot of one connected worker process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerInfo {
    pub worker_id: usize,
    pub pid: u32,
    /// False once the worker is draining.
    pub accepting: bool,
    /// Jobs running or reserved on it.
    pub in_flight: usize,
    pub completed: u64,
    /// Peak RSS from its last `done` frame.
    pub rss_kib: Option<u64>,
}

/// Runs jobs. The consumer only sees this seam.
#[async_trait]
pub trait Executor: Send + Sync {
    /// Task names the app registered (from the zygote's hello).
    fn registered(&self) -> &HashSet<String>;
    /// `task`'s delivery options (Celery's defaults for an unknown name).
    fn options(&self, task: &str) -> TaskOptions;
    /// Waits until in-flight < concurrency and some accepting worker has a free thread.
    async fn acquire(&self) -> Box<dyn Slot>;
}

/// A reserved thread. Dropping it unused releases the reservation.
#[async_trait]
pub trait Slot: Send {
    async fn run(self: Box<Self>, job: Job) -> Outcome;
    /// The process the job will most likely run in (for `track_started`).
    fn pid(&self) -> Option<u32> {
        None
    }
}

type Writer = mpsc::UnboundedSender<Vec<u8>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// No process; (re)launch pending.
    Gone,
    /// `fork` sent (pid once `forked` arrives) or process spawned; no `hello` yet.
    Launching {
        pid: Option<u32>,
    },
    Running {
        pid: u32,
        conn: u64,
    },
    /// Socket closed; waiting for the exit status.
    Exiting {
        pid: u32,
    },
}

impl Phase {
    fn pid(self) -> Option<u32> {
        match self {
            Self::Gone => None,
            Self::Launching { pid } => pid,
            Self::Running { pid, .. } | Self::Exiting { pid } => Some(pid),
        }
    }
}

struct Conn {
    worker_id: usize,
    pid: u32,
    tx: Writer,
    draining: bool,
    /// Reserved + in-flight jobs.
    used: usize,
    in_flight: HashMap<String, VecDeque<oneshot::Sender<Outcome>>>,
    /// Jobs whose hard time limit killed this process, with the limit.
    timed_out: HashMap<String, f64>,
    completed: u64,
    rss_kib: Option<u64>,
}

impl Conn {
    fn drain(&mut self) {
        if !self.draining {
            self.draining = true;
            let _ = self.tx.send(Outbound::Drain.encode());
        }
    }
}

struct ZygoteConn {
    pid: u32,
    tx: Writer,
}

#[derive(Default)]
struct State {
    /// `start` finished; launch failures are retried from now on.
    started: bool,
    shutting_down: bool,
    tasks: Option<Vec<String>>,
    options: Option<HashMap<String, TaskOptions>>,
    /// The zygote process we spawned, while it's alive.
    zygote_pid: Option<u32>,
    /// Its control connection, once it said hello. Dropping it closes the socket.
    zygote: Option<ZygoteConn>,
    zygote_restarting: bool,
    /// Indexed by worker_id.
    phases: Vec<Phase>,
    /// Bumped on every launch, so a launch deadline only fires for its own launch.
    launch_gen: Vec<u64>,
    failures: Vec<u32>,
    conns: HashMap<u64, Conn>,
    /// Exit statuses not yet consumed by a closed connection.
    exits: HashMap<u32, ExitStatus>,
    /// Spawn-mode worker processes alive.
    spawned: HashSet<u32>,
    /// The per-process memory limit; a derived one is turned off once a
    /// baseline (zygote or worker RSS at hello) shows it would always trip.
    memory_limit: MemoryLimit,
}

impl State {
    fn all_gone(&self) -> bool {
        self.conns.is_empty() && self.phases.iter().all(|p| *p == Phase::Gone)
    }
}

struct Inner {
    cfg: WorkerConfig,
    socket_dir: PathBuf,
    socket_path: PathBuf,
    state: Mutex<State>,
    /// Woken on every state change someone may wait for.
    changed: Notify,
    permits: Arc<Semaphore>,
    cancel: CancellationToken,
    next_conn: AtomicU64,
}

/// The default [`Executor`]: zygote-forked (or spawned) worker processes.
pub struct ProcessPool {
    inner: Arc<Inner>,
    registered: HashSet<String>,
    options: HashMap<String, TaskOptions>,
}

impl ProcessPool {
    /// Starts the zygote (or, with [`StartMethod::Spawn`], the first worker),
    /// waits until the app is loaded, then launches the workers. Fails, naming
    /// the error, if the app can't be loaded.
    pub async fn start(cfg: &WorkerConfig) -> Result<Self, PoolError> {
        let socket_dir = make_socket_dir()?;
        let socket_path = socket_dir.join("s");
        let listener = match UnixListener::bind(&socket_path) {
            Ok(l) => l,
            Err(e) => {
                let _ = std::fs::remove_dir_all(&socket_dir);
                return Err(e.into());
            }
        };
        let processes = cfg.sizing.processes.max(1);
        let memory_limit = MemoryLimit::new(
            cfg.max_memory_per_child_kib,
            system_memory_max(),
            self_rss_kib(),
            processes,
        );
        if let MemoryLimit::Disabled { .. } = memory_limit {
            tracing::warn!("memory limit {}", memory_limit.describe());
        }
        let inner = Arc::new(Inner {
            cfg: cfg.clone(),
            socket_dir,
            socket_path,
            state: Mutex::new(State {
                phases: vec![Phase::Gone; processes],
                launch_gen: vec![0; processes],
                failures: vec![0; processes],
                memory_limit,
                ..State::default()
            }),
            changed: Notify::new(),
            permits: Arc::new(Semaphore::new(cfg.sizing.concurrency.max(1))),
            cancel: CancellationToken::new(),
            next_conn: AtomicU64::new(1),
        });
        tokio::spawn(accept_loop(inner.clone(), listener));
        // From here on, dropping `pool` (an error return) kills what was started.
        let mut pool = Self {
            inner,
            registered: HashSet::new(),
            options: HashMap::new(),
        };
        match cfg.start_method {
            StartMethod::Fork => spawn_zygote(&pool.inner).await?,
            StartMethod::Spawn => start_spawned(&pool.inner).await?,
        }
        let inner = &pool.inner;
        let mut st = inner.lock();
        st.started = true;
        for wid in 0..processes {
            if st.phases[wid] == Phase::Gone {
                inner.launch(&mut st, wid);
            }
        }
        pool.registered = st.tasks.clone().unwrap_or_default().into_iter().collect();
        pool.options = st.options.clone().unwrap_or_default();
        drop(st);
        Ok(pool)
    }

    /// Warm shutdown: drain every worker (in-flight jobs finish), wait up to
    /// `timeout` (`None`: forever), kill what's left, then stop the zygote.
    pub async fn shutdown(&self, timeout: Option<Duration>) {
        let inner = &self.inner;
        {
            let mut st = inner.lock();
            st.shutting_down = true;
            for conn in st.conns.values_mut() {
                conn.drain();
            }
        }
        inner.notify();
        let all_gone = inner.wait_until(|st| st.all_gone().then_some(()));
        let drained = match timeout {
            Some(t) => tokio::time::timeout(t, all_gone).await.is_ok(),
            None => {
                all_gone.await;
                true
            }
        };
        if !drained {
            tracing::warn!("shutdown timed out; killing worker processes");
            inner.kill_workers();
            let _ = tokio::time::timeout(
                Duration::from_secs(5),
                inner.wait_until(|st| st.all_gone().then_some(())),
            )
            .await;
        }
        // Close the zygote's socket last; it exits on EOF.
        inner.lock().zygote = None;
        let _ = tokio::time::timeout(
            Duration::from_secs(5),
            inner.wait_until(|st| (st.zygote_pid.is_none() && st.spawned.is_empty()).then_some(())),
        )
        .await;
        inner.cancel.cancel(); // anything still running is killed (kill_on_drop)
        inner.fail_all_in_flight(ExitStatus::Unknown);
        let _ = std::fs::remove_dir_all(&inner.socket_dir);
    }

    /// Abort: SIGKILL the zygote and every worker now. In-flight jobs fail
    /// with `WorkerLostError` right away.
    pub fn kill(&self) {
        let inner = &self.inner;
        inner.kill_workers();
        let mut st = inner.lock();
        st.shutting_down = true;
        st.zygote = None;
        if let Some(pid) = st.zygote_pid {
            send_kill(pid);
        }
        drop(st);
        inner.cancel.cancel();
        inner.fail_all_in_flight(ExitStatus::Signal(libc::SIGKILL));
        inner.notify();
    }

    /// The per-process peak-RSS limit in KiB, if any.
    pub fn memory_limit_kib(&self) -> Option<u64> {
        self.memory_limit().kib()
    }

    /// The per-process memory limit and how it was set.
    pub fn memory_limit(&self) -> MemoryLimit {
        self.inner.lock().memory_limit
    }

    /// Connected worker processes, by worker_id.
    pub fn workers(&self) -> Vec<WorkerInfo> {
        let st = self.inner.lock();
        let mut out: Vec<WorkerInfo> = st
            .conns
            .values()
            .map(|c| WorkerInfo {
                worker_id: c.worker_id,
                pid: c.pid,
                accepting: !c.draining,
                in_flight: c.used,
                completed: c.completed,
                rss_kib: c.rss_kib,
            })
            .collect();
        out.sort_by_key(|w| (w.worker_id, w.pid));
        out
    }
}

impl Drop for ProcessPool {
    fn drop(&mut self) {
        if !self.inner.cancel.is_cancelled() {
            self.kill();
        }
        let _ = std::fs::remove_dir_all(&self.inner.socket_dir);
    }
}

#[async_trait]
impl Executor for ProcessPool {
    fn registered(&self) -> &HashSet<String> {
        &self.registered
    }

    fn options(&self, task: &str) -> TaskOptions {
        self.options.get(task).cloned().unwrap_or_default()
    }

    async fn acquire(&self) -> Box<dyn Slot> {
        let permit = self
            .inner
            .permits
            .clone()
            .acquire_owned()
            .await
            .expect("the pool semaphore is never closed");
        let inner = &self.inner;
        let conn = inner.wait_until(|st| inner.pick(st)).await;
        Box::new(PoolSlot {
            inner: inner.clone(),
            conn: Some(conn),
            _permit: permit,
        })
    }
}

struct PoolSlot {
    inner: Arc<Inner>,
    /// The connection holding our reservation, until the job is sent.
    conn: Option<u64>,
    _permit: OwnedSemaphorePermit,
}

impl PoolSlot {
    fn release(&mut self, st: &mut State) {
        if let Some(conn) = self.conn.take().and_then(|id| st.conns.get_mut(&id)) {
            conn.used = conn.used.saturating_sub(1);
        }
    }
}

impl Drop for PoolSlot {
    fn drop(&mut self) {
        if self.conn.is_some() {
            let inner = self.inner.clone();
            self.release(&mut inner.lock());
            inner.notify();
        }
    }
}

#[async_trait]
impl Slot for PoolSlot {
    fn pid(&self) -> Option<u32> {
        let st = self.inner.lock();
        self.conn.and_then(|id| st.conns.get(&id)).map(|c| c.pid)
    }

    async fn run(mut self: Box<Self>, job: Job) -> Outcome {
        let inner = self.inner.clone();
        let mut frame = Some(Outbound::Run { job: &job }.encode());
        let (mut rx, conn_id) = loop {
            let notified = inner.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut st = inner.lock();
                if inner.cancel.is_cancelled() {
                    // Killed or shut down: nothing will ever run it.
                    self.release(&mut st);
                    return Outcome::worker_lost(job.id.clone(), ExitStatus::Unknown);
                }
                let bound = self
                    .conn
                    .and_then(|id| st.conns.get_mut(&id))
                    .filter(|c| !c.draining);
                if let Some(conn) = bound {
                    let (tx, rx) = oneshot::channel();
                    conn.in_flight
                        .entry(job.id.clone())
                        .or_default()
                        .push_back(tx);
                    // A closed writer means the socket is closing: the EOF
                    // handler fails this job with WorkerLostError.
                    let _ = conn.tx.send(frame.take().expect("sent once"));
                    // The reservation now belongs to the in-flight job.
                    let conn_id = self.conn.take().expect("bound above");
                    break (rx, conn_id);
                }
                // The reserved worker died or is draining: move to another one.
                self.release(&mut st);
                if let Some(id) = inner.pick(&mut st) {
                    self.conn = Some(id);
                    continue;
                }
            }
            notified.await;
        };
        if let Some(hard) = job.time_limit {
            let limit = Duration::try_from_secs_f64(hard).unwrap_or(Duration::ZERO);
            match tokio::time::timeout(limit, &mut rx).await {
                Ok(r) => return r.unwrap_or_else(|_| lost(&job)),
                Err(_) => inner.hard_limit_exceeded(conn_id, &job, hard),
            }
        }
        rx.await.unwrap_or_else(|_| lost(&job))
    }
}

fn lost(job: &Job) -> Outcome {
    Outcome::worker_lost(job.id.clone(), ExitStatus::Unknown)
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn notify(&self) {
        self.changed.notify_waiters();
    }

    /// Waits until `f` returns `Some`, re-checking on every state change.
    async fn wait_until<T>(&self, mut f: impl FnMut(&mut State) -> Option<T>) -> T {
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(v) = f(&mut self.lock()) {
                return v;
            }
            notified.await;
        }
    }

    /// Reserves a thread on the accepting worker with the most free threads.
    fn pick(&self, st: &mut State) -> Option<u64> {
        let threads = self.cfg.sizing.threads.max(1);
        let (id, conn) = st
            .conns
            .iter_mut()
            .filter(|(_, c)| !c.draining && c.used < threads)
            .max_by_key(|(_, c)| (threads - c.used, Reverse(c.worker_id)))?;
        conn.used += 1;
        Some(*id)
    }

    /// `job` outlived its hard limit: kill its process. Its EOF handler then
    /// fails it with `TimeLimitExceeded` (and its siblings with `WorkerLostError`).
    fn hard_limit_exceeded(&self, conn_id: u64, job: &Job, hard: f64) {
        let mut st = self.lock();
        let Some(conn) = st.conns.get_mut(&conn_id) else {
            return; // the process is gone already; its EOF handler resolves the job
        };
        if !conn.in_flight.contains_key(&job.id) {
            return; // it finished as the limit hit: its outcome is on the way
        }
        conn.timed_out.insert(job.id.clone(), hard);
        let pid = conn.pid;
        drop(st);
        tracing::error!(
            "Hard time limit ({hard}s) exceeded for {}[{}]",
            job.task,
            job.id
        );
        send_kill(pid);
    }

    /// After cancellation no EOF handler runs: resolve every job still in flight.
    fn fail_all_in_flight(&self, status: ExitStatus) {
        let mut st = self.lock();
        let conns: Vec<Conn> = st.conns.drain().map(|(_, c)| c).collect();
        st.phases.fill(Phase::Gone);
        drop(st);
        for conn in conns {
            for (id, senders) in conn.in_flight {
                for tx in senders {
                    let _ = tx.send(Outcome::worker_lost(id.clone(), status));
                }
            }
        }
        self.notify();
    }

    fn kill_workers(&self) {
        let st = self.lock();
        let pids: HashSet<u32> = st
            .phases
            .iter()
            .filter_map(|p| p.pid())
            .chain(st.conns.values().map(|c| c.pid))
            .chain(st.spawned.iter().copied())
            .collect();
        drop(st);
        for pid in pids {
            send_kill(pid);
        }
    }

    /// Starts a process for `wid` (fork from the zygote, or spawn).
    fn launch(self: &Arc<Self>, st: &mut State, wid: usize) {
        if st.shutting_down || self.cancel.is_cancelled() {
            st.phases[wid] = Phase::Gone;
            return;
        }
        match self.cfg.start_method {
            StartMethod::Fork => match &st.zygote {
                Some(z) => {
                    let frame = Outbound::Fork {
                        worker_id: wid,
                        threads: self.cfg.sizing.threads.max(1),
                    };
                    let _ = z.tx.send(frame.encode());
                    st.phases[wid] = Phase::Launching { pid: None };
                    self.launch_deadline(st, wid);
                }
                // Launched once a new zygote is up.
                None => st.phases[wid] = Phase::Gone,
            },
            StartMethod::Spawn => match spawn_worker(self, st, wid) {
                Ok((pid, _)) => {
                    st.phases[wid] = Phase::Launching { pid: Some(pid) };
                    self.launch_deadline(st, wid);
                }
                Err(e) => {
                    tracing::error!("could not start worker process {wid}: {e}");
                    st.phases[wid] = Phase::Gone;
                    st.failures[wid] += 1;
                    self.launch_later(wid, backoff(st.failures[wid]));
                }
            },
        }
    }

    /// Arms the deadline of the launch just made for `wid`: a process that
    /// hasn't said hello by then (the zygote died after forking it, it hangs
    /// importing the app, ...) is killed and its slot relaunched with backoff.
    /// Without it the slot would stay `Launching`, consuming nothing, forever.
    fn launch_deadline(self: &Arc<Self>, st: &mut State, wid: usize) {
        st.launch_gen[wid] += 1;
        let generation = st.launch_gen[wid];
        let timeout = self.cfg.launch_timeout();
        let inner = self.clone();
        tokio::spawn(async move {
            tokio::select! {
                () = inner.cancel.cancelled() => return,
                () = tokio::time::sleep(timeout) => {}
            }
            let mut st = inner.lock();
            let Phase::Launching { pid } = st.phases[wid] else {
                return;
            };
            if st.launch_gen[wid] != generation {
                return;
            }
            match pid {
                Some(pid) => {
                    tracing::error!(
                        "worker {wid} (pid {pid}) did not start within {timeout:?}; killing it"
                    );
                    send_kill(pid);
                }
                None => tracing::error!(
                    "worker {wid} was not forked within {timeout:?}; launching it again"
                ),
            }
            // Its exit, when reported, matches no slot and is ignored.
            st.phases[wid] = Phase::Gone;
            st.failures[wid] += 1;
            inner.launch_later(wid, backoff(st.failures[wid]));
            drop(st);
            inner.notify();
        });
    }

    fn launch_later(self: &Arc<Self>, wid: usize, delay: Duration) {
        let inner = self.clone();
        tokio::spawn(async move {
            tokio::select! {
                () = inner.cancel.cancelled() => return,
                () = tokio::time::sleep(delay) => {}
            }
            let mut st = inner.lock();
            if st.started && st.phases[wid] == Phase::Gone {
                inner.launch(&mut st, wid);
            }
        });
    }

    fn on_zygote_hello(
        &self,
        pid: u32,
        tasks: Vec<String>,
        options: Option<HashMap<String, TaskOptions>>,
        rss_kib: Option<u64>,
        tx: Writer,
    ) -> bool {
        let mut st = self.lock();
        if st.zygote_pid != Some(pid) {
            tracing::warn!("ignoring unknown zygote (pid {pid})");
            return false;
        }
        if let Some(rss) = rss_kib {
            check_baseline(&mut st, rss);
        }
        st.zygote = Some(ZygoteConn { pid, tx });
        st.tasks.get_or_insert(tasks);
        if st.options.is_none() {
            st.options = options;
        }
        drop(st);
        self.notify();
        true
    }

    fn on_forked(&self, wid: usize, pid: u32) {
        let mut st = self.lock();
        if st.phases.get(wid) == Some(&Phase::Launching { pid: None }) {
            st.phases[wid] = Phase::Launching { pid: Some(pid) };
        }
    }

    /// A worker process ended (reported by the zygote, or a spawned child's wait).
    fn on_exited(self: &Arc<Self>, pid: u32, status: ExitStatus) {
        let mut st = self.lock();
        st.spawned.remove(&pid);
        let Some(wid) = st.phases.iter().position(|p| p.pid() == Some(pid)) else {
            drop(st);
            self.notify();
            return;
        };
        match st.phases[wid] {
            Phase::Launching { .. } if st.started => {
                tracing::warn!("worker {wid} (pid {pid}) exited with {status} before it was ready");
                st.phases[wid] = Phase::Gone;
                st.failures[wid] += 1;
                self.launch_later(wid, backoff(st.failures[wid]));
            }
            // Consumed by the connection's EOF handler, or by `start`.
            _ => {
                st.exits.insert(pid, status);
            }
        }
        drop(st);
        self.notify();
    }

    /// The zygote's control socket closed: it died (or was told to stop).
    fn zygote_gone(self: &Arc<Self>, pid: u32) {
        let mut st = self.lock();
        if st.zygote.as_ref().map(|z| z.pid) != Some(pid) {
            return;
        }
        st.zygote = None;
        for phase in &mut st.phases {
            // The fork request may never have been read.
            if *phase == (Phase::Launching { pid: None }) {
                *phase = Phase::Gone;
            }
        }
        if st.shutting_down || st.zygote_restarting || self.cancel.is_cancelled() {
            return;
        }
        tracing::error!("the zygote (pid {pid}) died; starting a new one");
        st.zygote_restarting = true;
        drop(st);
        tokio::spawn(restart_zygote(self.clone()));
        self.notify();
    }

    fn on_worker_hello(
        &self,
        wid: usize,
        pid: u32,
        tasks: Option<Vec<String>>,
        options: Option<HashMap<String, TaskOptions>>,
        rss_kib: Option<u64>,
        tx: Writer,
    ) -> Option<u64> {
        let mut st = self.lock();
        if wid >= st.phases.len() {
            tracing::warn!("ignoring worker with unknown id {wid} (pid {pid})");
            return None;
        }
        // Another process owns the slot: this one is from a launch that missed
        // its deadline and was replaced (a slow zygote can fork both). Kill it,
        // or the slot would run two processes.
        let owner = match st.phases[wid] {
            Phase::Launching { pid: Some(owner) } => Some(owner),
            Phase::Running { pid: owner, .. } | Phase::Exiting { pid: owner } => Some(owner),
            Phase::Launching { pid: None } | Phase::Gone => None,
        };
        if let Some(owner) = owner.filter(|&owner| owner != pid) {
            tracing::warn!("killing stale worker {wid} (pid {pid}; the slot has pid {owner})");
            send_kill(pid);
            return None;
        }
        if let Some(rss) = rss_kib {
            check_baseline(&mut st, rss);
        }
        if let Some(tasks) = tasks {
            st.tasks.get_or_insert(tasks);
        }
        if st.options.is_none() {
            st.options = options;
        }
        let id = self.next_conn.fetch_add(1, Ordering::Relaxed);
        let mut conn = Conn {
            worker_id: wid,
            pid,
            tx,
            draining: false,
            used: 0,
            in_flight: HashMap::new(),
            timed_out: HashMap::new(),
            completed: 0,
            rss_kib: None,
        };
        if st.shutting_down {
            conn.drain();
        }
        st.phases[wid] = Phase::Running { pid, conn: id };
        // `failures` is reset by its first completed job, not here: a worker
        // that dies right after hello (an import side effect that crashes
        // after fork) must not be re-forked in a tight loop.
        st.conns.insert(id, conn);
        drop(st);
        tracing::info!("worker {wid} ready (pid {pid})");
        self.notify();
        Some(id)
    }

    fn on_done(&self, conn_id: u64, outcome: &Value, rss_kib: u64, wants_drain: bool) {
        let outcome = parse_outcome(outcome).or_else(|e| {
            tracing::error!("bad outcome from worker: {e}");
            let id = outcome.get("id").and_then(Value::as_str).ok_or(())?;
            Ok::<_, ()>(Outcome::failure(
                id.to_owned(),
                ExceptionInfo {
                    exc_type: "WorkerProtocolError".into(),
                    exc_message: vec![Value::String(e)],
                    exc_module: "burmese".into(),
                },
            ))
        });
        let mut st = self.lock();
        let memory_limit = st.memory_limit.kib();
        let Some(conn) = st.conns.get_mut(&conn_id) else {
            return;
        };
        conn.completed += 1;
        conn.rss_kib = Some(rss_kib);
        conn.used = conn.used.saturating_sub(1);
        // Stop handing it work before anyone learns a thread is free.
        if !conn.draining {
            let (wid, pid) = (conn.worker_id, conn.pid);
            let reason = if wants_drain {
                Some("asked to be replaced".to_owned())
            } else if let Some(limit) = memory_limit.filter(|l| rss_kib > *l) {
                Some(format!(
                    "peak RSS {rss_kib} KiB exceeds the {limit} KiB limit"
                ))
            } else {
                self.cfg
                    .max_tasks_per_child
                    .filter(|max| conn.completed >= *max)
                    .map(|max| format!("ran {max} tasks (max_tasks_per_child)"))
            };
            if let Some(reason) = reason {
                tracing::info!("draining worker {wid} (pid {pid}): {reason}");
                conn.drain();
            }
        }
        let sender = outcome.as_ref().ok().and_then(|o| {
            let queue = conn.in_flight.get_mut(&o.id)?;
            let tx = queue.pop_front();
            if queue.is_empty() {
                conn.in_flight.remove(&o.id);
            }
            tx
        });
        if conn.completed == 1 {
            let wid = conn.worker_id;
            st.failures[wid] = 0;
        }
        drop(st);
        self.notify();
        match (outcome, sender) {
            (Ok(o), Some(tx)) => {
                let _ = tx.send(o);
            }
            (Ok(o), None) => tracing::warn!("outcome for unknown job {}", o.id),
            (Err(()), _) => {}
        }
    }

    /// A worker's socket closed: it exited. Fails its in-flight jobs and replaces it.
    async fn on_worker_eof(self: &Arc<Self>, conn_id: u64) {
        let (wid, pid, jobs, completed, timed_out) = {
            let mut st = self.lock();
            let Some(conn) = st.conns.remove(&conn_id) else {
                return;
            };
            let wid = conn.worker_id;
            if st.phases[wid]
                == (Phase::Running {
                    pid: conn.pid,
                    conn: conn_id,
                })
            {
                st.phases[wid] = Phase::Exiting { pid: conn.pid };
            }
            (
                wid,
                conn.pid,
                conn.in_flight,
                conn.completed,
                conn.timed_out,
            )
        };
        self.notify(); // slots reserved on it move elsewhere
        let status = tokio::time::timeout(
            EXIT_STATUS_WAIT,
            self.wait_until(|st| st.exits.remove(&pid)),
        )
        .await
        .unwrap_or(ExitStatus::Unknown);
        let lost: Vec<_> = jobs.into_iter().collect();
        if lost.is_empty() {
            tracing::info!("worker {wid} (pid {pid}) exited with {status}");
        } else {
            tracing::error!(
                "worker {wid} (pid {pid}) exited prematurely with {status} ({} jobs in flight)",
                lost.iter().map(|(_, q)| q.len()).sum::<usize>()
            );
        }
        for (id, senders) in lost {
            for tx in senders {
                let outcome = match timed_out.get(&id) {
                    Some(&hard) => Outcome::time_limit_exceeded(id.clone(), hard),
                    None => Outcome::worker_lost(id.clone(), status),
                };
                let _ = tx.send(outcome);
            }
        }
        let mut st = self.lock();
        st.exits.remove(&pid);
        if st.phases[wid] == (Phase::Exiting { pid }) {
            st.phases[wid] = Phase::Gone;
            match relaunch_delay(completed, &mut st.failures[wid]) {
                None => self.launch(&mut st, wid),
                Some(delay) => {
                    tracing::warn!(
                        "worker {wid} (pid {pid}) exited without completing a task; \
                         relaunching in {delay:?}"
                    );
                    self.launch_later(wid, delay);
                }
            }
        }
        drop(st);
        self.notify();
    }
}

/// When to replace a worker whose socket closed after `completed` jobs: at once
/// if it did any work, else after a growing backoff (it may crash every time).
fn relaunch_delay(completed: u64, failures: &mut u32) -> Option<Duration> {
    if completed > 0 {
        return None;
    }
    *failures += 1;
    Some(backoff(*failures))
}

/// Turns a derived memory limit off if it isn't above `rss` (a baseline).
fn check_baseline(st: &mut State, rss_kib: u64) {
    let before = st.memory_limit;
    st.memory_limit = before.against_baseline(rss_kib);
    if st.memory_limit != before {
        tracing::warn!("memory limit {}", st.memory_limit.describe());
    }
}

fn backoff(failures: u32) -> Duration {
    Duration::from_millis(100u64.saturating_mul(1 << failures.min(7))).min(Duration::from_secs(10))
}

fn send_kill(pid: u32) {
    if pid > 0 {
        // SAFETY: kill(2) has no memory-safety preconditions.
        unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
    }
}

/// A private (0700) directory for the control socket. Kept short: `sun_path`
/// is about 104 bytes on macOS.
fn make_socket_dir() -> std::io::Result<PathBuf> {
    static N: AtomicU64 = AtomicU64::new(0);
    let base = std::env::temp_dir();
    loop {
        let n = N.fetch_add(1, Ordering::Relaxed);
        let dir = base.join(format!("burmese-{}-{n}", std::process::id()));
        match std::fs::DirBuilder::new().mode(0o700).create(&dir) {
            Ok(()) => return Ok(dir),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists && n < 10_000 => continue,
            Err(e) => return Err(e),
        }
    }
}

fn child_command(inner: &Inner, args: &[String]) -> Command {
    let cfg = &inner.cfg;
    let mut cmd = Command::new(&cfg.python);
    cmd.arg("-m")
        .arg("burmese._child")
        .args(args)
        .arg("--app")
        .arg(&cfg.app)
        .arg("--socket")
        .arg(&inner.socket_path)
        .arg("--loglevel")
        .arg(&cfg.log_level)
        .current_dir(&cfg.cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    // Children ignore SIGINT and SIGTERM from the moment they exist: a
    // terminal's Ctrl-C, systemd's KillMode=control-group, `tini -g` or
    // `kill -TERM -<pgid>` reach the whole process group, and only the
    // supervisor decides how to shut down (it stops children by draining,
    // closing their socket, or SIGKILL). SIG_IGN survives exec, so this also
    // covers the interpreter's startup, before `burmese._child` sets it itself.
    // SAFETY: signal(2) is async-signal-safe, and nothing else runs in the hook.
    unsafe {
        cmd.pre_exec(|| {
            libc::signal(libc::SIGINT, libc::SIG_IGN);
            libc::signal(libc::SIGTERM, libc::SIG_IGN);
            Ok(())
        });
    }
    cmd
}

/// The last lines a child wrote to stderr.
#[derive(Clone, Default)]
struct Tail(Arc<Mutex<VecDeque<String>>>);

/// A child's stderr tail and the task reading its stderr pipe.
type Stderr = (Tail, Option<JoinHandle<()>>);

impl Tail {
    fn push(&self, line: String) {
        let mut lines = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if lines.len() == TAIL_LINES {
            lines.pop_front();
        }
        lines.push_back(line);
    }

    /// Waits (briefly) for the stderr pipe to drain, then joins the lines.
    async fn collect(&self, reader: Option<JoinHandle<()>>) -> String {
        if let Some(reader) = reader {
            let _ = tokio::time::timeout(Duration::from_secs(2), reader).await;
        }
        let lines = self.0.lock().unwrap_or_else(|e| e.into_inner());
        lines.iter().cloned().collect::<Vec<_>>().join("\n")
    }
}

/// Forwards a child's stdout/stderr to the log, line by line, for as long as
/// any process (forked workers inherit the zygote's pipes) holds them open.
/// Celery logs redirected task output at WARNING too.
fn forward_stdio(child: &mut Child, label: String) -> Stderr {
    let tail = Tail::default();
    if let Some(out) = child.stdout.take() {
        tokio::spawn(forward_lines(out, label.clone(), "stdout", None));
    }
    let err = child
        .stderr
        .take()
        .map(|err| tokio::spawn(forward_lines(err, label, "stderr", Some(tail.clone()))));
    (tail, err)
}

async fn forward_lines(
    r: impl AsyncRead + Unpin,
    label: String,
    stream: &'static str,
    tail: Option<Tail>,
) {
    let mut r = BufReader::new(r);
    let mut line = Vec::new();
    loop {
        line.clear();
        // Bounded: a task printing megabytes without a newline must not grow
        // this buffer without limit. Longer lines are forwarded in pieces.
        match (&mut r)
            .take(MAX_LINE as u64)
            .read_until(b'\n', &mut line)
            .await
        {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
        let split = line.len() >= MAX_LINE && !line.ends_with(b"\n");
        let mut text = String::from_utf8_lossy(&line).trim_end().to_owned();
        if split {
            text.push_str(SPLIT_MARKER);
        }
        tracing::warn!(target: CHILD_TARGET, "{label} {stream}: {text}");
        if let Some(tail) = &tail {
            tail.push(text);
        }
    }
}

fn start_error(what: &str, inner: &Inner, status: ExitStatus, output: &str) -> PoolError {
    PoolError::Start(format!(
        "the {what} exited with {status} before it was ready; could not load app {:?} \
         (python {}, cwd {}). Last output:\n{output}",
        inner.cfg.app,
        inner.cfg.python.display(),
        inner.cfg.cwd.display(),
    ))
}

/// Spawns a zygote and waits for its hello (or its death).
async fn spawn_zygote(inner: &Arc<Inner>) -> Result<(), PoolError> {
    let (mut child, pid, tail, stderr) = {
        let mut st = inner.lock();
        let mut child = child_command(inner, &["zygote".into()])
            .spawn()
            .map_err(|e| {
                PoolError::Start(format!("could not run {}: {e}", inner.cfg.python.display()))
            })?;
        let pid = child.id().unwrap_or(0);
        // Under the lock, so its hello can't arrive before we know its pid.
        st.zygote_pid = Some(pid);
        let (tail, stderr) = forward_stdio(&mut child, format!("zygote[{pid}]"));
        (child, pid, tail, stderr)
    };
    let ready = inner.wait_until(|st| {
        st.zygote
            .as_ref()
            .is_some_and(|z| z.pid == pid)
            .then_some(())
    });
    tokio::select! {
        () = ready => {}
        status = child.wait() => {
            let status = status.map_or(ExitStatus::Unknown, ExitStatus::from_std);
            {
                let mut st = inner.lock();
                if st.zygote_pid == Some(pid) {
                    st.zygote_pid = None;
                }
            }
            inner.notify();
            return Err(start_error("zygote", inner, status, &tail.collect(stderr).await));
        }
        () = inner.cancel.cancelled() => {
            return Err(PoolError::Start("the pool was stopped while starting".into()));
        }
    }
    tracing::info!("zygote ready (pid {pid})");
    tokio::spawn(watch_zygote(inner.clone(), child, pid));
    Ok(())
}

async fn watch_zygote(inner: Arc<Inner>, mut child: Child, pid: u32) {
    tokio::select! {
        status = child.wait() => {
            let status = status.map_or(ExitStatus::Unknown, ExitStatus::from_std);
            tracing::info!("zygote (pid {pid}) exited with {status}");
        }
        () = inner.cancel.cancelled() => {
            let _ = child.start_kill();
            let _ = child.wait().await;
        }
    }
    {
        let mut st = inner.lock();
        if st.zygote_pid == Some(pid) {
            st.zygote_pid = None;
        }
    }
    inner.zygote_gone(pid);
    inner.notify();
}

async fn restart_zygote(inner: Arc<Inner>) {
    let mut delay = Duration::from_secs(1);
    loop {
        if inner.cancel.is_cancelled() || inner.lock().shutting_down {
            break;
        }
        match spawn_zygote(&inner).await {
            Ok(()) => break,
            Err(e) => {
                tracing::error!("could not restart the zygote: {e}");
                tokio::select! {
                    () = inner.cancel.cancelled() => break,
                    () = tokio::time::sleep(delay) => {}
                }
                delay = (delay * 2).min(Duration::from_secs(30));
            }
        }
    }
    let mut st = inner.lock();
    st.zygote_restarting = false;
    for wid in 0..st.phases.len() {
        if st.phases[wid] == Phase::Gone {
            inner.launch(&mut st, wid);
        }
    }
    drop(st);
    inner.notify();
}

/// Spawns a `worker`-mode process (start method spawn) and watches it.
fn spawn_worker(inner: &Arc<Inner>, st: &mut State, wid: usize) -> std::io::Result<(u32, Stderr)> {
    let args = [
        "worker".to_owned(),
        "--worker-id".to_owned(),
        wid.to_string(),
        "--threads".to_owned(),
        inner.cfg.sizing.threads.max(1).to_string(),
    ];
    let mut child = child_command(inner, &args).spawn()?;
    let pid = child.id().unwrap_or(0);
    let tail = forward_stdio(&mut child, format!("worker-{wid}[{pid}]"));
    st.spawned.insert(pid);
    tokio::spawn(watch_spawned(inner.clone(), child, pid));
    Ok((pid, tail))
}

async fn watch_spawned(inner: Arc<Inner>, mut child: Child, pid: u32) {
    let status = tokio::select! {
        status = child.wait() => status.map_or(ExitStatus::Unknown, ExitStatus::from_std),
        () = inner.cancel.cancelled() => {
            let _ = child.start_kill();
            let _ = child.wait().await;
            ExitStatus::Signal(libc::SIGKILL)
        }
    };
    inner.on_exited(pid, status);
}

/// Spawn mode has no zygote: worker 0 loads the app and its hello carries the tasks.
async fn start_spawned(inner: &Arc<Inner>) -> Result<(), PoolError> {
    let (pid, (tail, stderr)) = {
        let mut st = inner.lock();
        let (pid, tail) = spawn_worker(inner, &mut st, 0).map_err(|e| {
            PoolError::Start(format!("could not run {}: {e}", inner.cfg.python.display()))
        })?;
        st.phases[0] = Phase::Launching { pid: Some(pid) };
        (pid, tail)
    };
    let ready = inner.wait_until(|st| {
        if st.tasks.is_some() {
            Some(Ok(()))
        } else {
            st.exits.remove(&pid).map(Err)
        }
    });
    match ready.await {
        Ok(()) => Ok(()),
        Err(status) => {
            inner.lock().phases[0] = Phase::Gone;
            Err(start_error(
                "worker process",
                inner,
                status,
                &tail.collect(stderr).await,
            ))
        }
    }
}

async fn accept_loop(inner: Arc<Inner>, listener: UnixListener) {
    loop {
        tokio::select! {
            () = inner.cancel.cancelled() => return,
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    tokio::spawn(handle_conn(inner.clone(), stream));
                }
                Err(e) => {
                    tracing::error!("worker socket accept failed: {e}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }
}

async fn next_frame(
    cancel: &CancellationToken,
    frames: &mut FrameReader<OwnedReadHalf>,
) -> Option<Inbound> {
    tokio::select! {
        () = cancel.cancelled() => None,
        frame = frames.next() => frame,
    }
}

async fn handle_conn(inner: Arc<Inner>, stream: UnixStream) {
    let (rd, wr) = stream.into_split();
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(write_loop(inner.cancel.clone(), wr, rx));
    let cancel = inner.cancel.clone();
    let mut frames = FrameReader::new(rd);
    match next_frame(&cancel, &mut frames).await {
        Some(Inbound::ZygoteHello {
            pid,
            tasks,
            rss_kib,
            options,
        }) => {
            if !inner.on_zygote_hello(pid, tasks, options, rss_kib, tx) {
                return;
            }
            while let Some(frame) = next_frame(&cancel, &mut frames).await {
                match frame {
                    Inbound::Forked { worker_id, pid } => inner.on_forked(worker_id, pid),
                    Inbound::Exited {
                        pid,
                        exitcode,
                        signal,
                        ..
                    } => inner.on_exited(pid, ExitStatus::from_frame(exitcode, signal)),
                    other => tracing::warn!("unexpected frame from the zygote: {other:?}"),
                }
            }
            if !cancel.is_cancelled() {
                inner.zygote_gone(pid);
            }
        }
        Some(Inbound::Hello {
            worker_id,
            pid,
            tasks,
            rss_kib,
            options,
        }) => {
            let Some(conn) = inner.on_worker_hello(worker_id, pid, tasks, options, rss_kib, tx)
            else {
                return;
            };
            while let Some(frame) = next_frame(&cancel, &mut frames).await {
                match frame {
                    Inbound::Done {
                        outcome,
                        rss_kib,
                        drain,
                    } => inner.on_done(conn, &outcome, rss_kib, drain),
                    other => tracing::warn!("unexpected frame from worker {worker_id}: {other:?}"),
                }
            }
            if !cancel.is_cancelled() {
                inner.on_worker_eof(conn).await;
            }
        }
        Some(other) => tracing::warn!("unexpected first frame on the worker socket: {other:?}"),
        None => {}
    }
}

/// Owns a connection's write half. When every sender is dropped, it shuts the
/// socket down (the peer sees EOF).
async fn write_loop(
    cancel: CancellationToken,
    mut wr: OwnedWriteHalf,
    mut rx: mpsc::UnboundedReceiver<Vec<u8>>,
) {
    loop {
        tokio::select! {
            () = cancel.cancelled() => break,
            msg = rx.recv() => match msg {
                Some(buf) => {
                    if wr.write_all(&buf).await.is_err() {
                        break;
                    }
                }
                None => break,
            }
        }
    }
    let _ = wr.shutdown().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_status_display_matches_billiard() {
        assert_eq!(ExitStatus::Code(1).to_string(), "exitcode 1");
        assert_eq!(ExitStatus::Signal(9).to_string(), "signal 9 (SIGKILL)");
        assert_eq!(
            ExitStatus::from_frame(None, Some(libc::SIGSEGV)).to_string(),
            format!("signal {} (SIGSEGV)", libc::SIGSEGV)
        );
        assert_eq!(ExitStatus::from_frame(Some(0), None), ExitStatus::Code(0));
        assert_eq!(ExitStatus::from_frame(None, None), ExitStatus::Unknown);
    }

    #[test]
    fn worker_lost_outcome() {
        let o = Outcome::worker_lost("abc".into(), ExitStatus::Code(1));
        assert_eq!(o.state, OutcomeState::Failure);
        assert_eq!(
            o.exception,
            Some(ExceptionInfo {
                exc_type: "WorkerLostError".into(),
                exc_message: vec![Value::String(
                    "Worker exited prematurely: exitcode 1.".into()
                )],
                exc_module: "billiard.exceptions".into(),
            })
        );
    }

    #[tokio::test]
    async fn child_output_lines_are_capped() {
        // A task printing 200 KiB without a newline must not grow the buffer
        // without bound: it is forwarded in pieces of at most MAX_LINE bytes.
        let mut input = vec![b'x'; 200 * 1024];
        input.extend_from_slice(b"\nshort\n");
        let tail = Tail::default();
        forward_lines(&input[..], "w".into(), "stdout", Some(tail.clone())).await;
        let lines = tail.collect(None).await;
        let lines: Vec<&str> = lines.split('\n').collect();
        assert_eq!(
            lines.len(),
            5,
            "4 pieces of the long line, then the short one"
        );
        for piece in &lines[..3] {
            assert!(piece.starts_with(&"x".repeat(MAX_LINE)), "{}", piece.len());
            assert!(
                piece.ends_with(SPLIT_MARKER),
                "{}",
                &piece[piece.len() - 40..]
            );
        }
        assert_eq!(lines[3], "x".repeat(200 * 1024 - 3 * MAX_LINE));
        assert_eq!(lines[4], "short");
    }

    fn test_inner(processes: usize) -> Arc<Inner> {
        let dir = std::env::temp_dir();
        Arc::new(Inner {
            cfg: WorkerConfig::new("proj", "/usr/bin/python3"),
            socket_path: dir.join("unused"),
            socket_dir: dir,
            state: Mutex::new(State {
                phases: vec![Phase::Gone; processes],
                launch_gen: vec![0; processes],
                failures: vec![0; processes],
                ..State::default()
            }),
            changed: Notify::new(),
            permits: Arc::new(Semaphore::new(1)),
            cancel: CancellationToken::new(),
            next_conn: AtomicU64::new(1),
        })
    }

    fn hello(inner: &Inner, pid: u32) -> Option<u64> {
        let (tx, _rx) = mpsc::unbounded_channel();
        inner.on_worker_hello(0, pid, None, None, None, tx)
    }

    fn exits_within(child: &mut std::process::Child, limit: Duration) -> bool {
        let deadline = std::time::Instant::now() + limit;
        while std::time::Instant::now() < deadline {
            if child.try_wait().unwrap().is_some() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        false
    }

    /// A slow zygote answers a launch that missed its deadline after the slot
    /// was relaunched: both forks say hello, only one may own the slot.
    #[test]
    fn late_fork_after_relaunch_leaves_one_worker() {
        let sleeper = || {
            std::process::Command::new("sleep")
                .arg("60")
                .spawn()
                .unwrap()
        };
        for first_hello_wins in [true, false] {
            let inner = test_inner(1);
            let (mut a, mut b) = (sleeper(), sleeper());
            // The relaunch is waiting for its pid; the zygote reports the
            // original fork (a) first, then the relaunch's (b).
            inner.lock().phases[0] = Phase::Launching { pid: None };
            inner.on_forked(0, a.id());
            inner.on_forked(0, b.id());
            if first_hello_wins {
                assert!(hello(&inner, a.id()).is_some());
            }
            assert_eq!(hello(&inner, b.id()), None, "b is refused");
            assert!(exits_within(&mut b, Duration::from_secs(5)), "b is killed");
            if !first_hello_wins {
                assert!(hello(&inner, a.id()).is_some());
            }
            let st = inner.lock();
            assert_eq!(st.conns.len(), 1);
            assert!(matches!(st.phases[0], Phase::Running { pid, .. } if pid == a.id()));
            drop(st);
            assert!(a.try_wait().unwrap().is_none(), "a keeps running");
            a.kill().unwrap();
            a.wait().unwrap();
        }
    }

    #[test]
    fn relaunch_backs_off_until_a_job_completes() {
        let mut failures = 0;
        // Crashing again and again before completing anything: growing delays.
        assert_eq!(relaunch_delay(0, &mut failures), Some(backoff(1)));
        assert_eq!(relaunch_delay(0, &mut failures), Some(backoff(2)));
        assert_eq!(relaunch_delay(0, &mut failures), Some(backoff(3)));
        assert!(backoff(3) > backoff(1));
        // A worker that did work (drained, recycled, crashed mid-task): at once.
        assert_eq!(relaunch_delay(5, &mut failures), None);
        assert_eq!(failures, 3, "only a completed job resets the count");
    }

    #[test]
    fn backoff_grows_and_caps() {
        assert_eq!(backoff(1), Duration::from_millis(200));
        assert!(backoff(3) > backoff(2));
        assert_eq!(backoff(30), Duration::from_secs(10));
    }
}
