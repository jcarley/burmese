//! Process pool against the real zygote/worker processes and the Django test app.
//!
//! Needs `BURMESE_PY` (the repo venv python with burmese installed; `make test-rust`
//! sets it). Without it every test is skipped at runtime.
use burmese_worker::{
    Executor, Job, Outcome, OutcomeState, PoolError, ProcessPool, Sizing, StartMethod, TaskOptions,
    WorkerConfig,
};
use serde_json::{Map, Value, json};
use std::path::PathBuf;
use std::time::Duration;
use tokio::time::timeout;

const T: Duration = Duration::from_secs(60);

fn config(processes: usize, threads: usize) -> Option<WorkerConfig> {
    let Ok(py) = std::env::var("BURMESE_PY") else {
        eprintln!("skipping: BURMESE_PY is not set");
        return None;
    };
    let mut cfg = WorkerConfig::new("proj", py);
    cfg.cwd = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testapps/django_app");
    cfg.sizing = Sizing {
        processes,
        threads,
        concurrency: processes * threads,
    };
    Some(cfg)
}

fn job(task: &str, args: Vec<Value>) -> Job {
    let id = uuid::Uuid::new_v4().to_string();
    let task = format!("sampleapp.tasks.{task}");
    Job {
        request: json!({"id": id, "task": task, "root_id": id, "retries": 0,
                        "hostname": "burmese@test"}),
        id,
        task,
        args,
        kwargs: Map::new(),
        time_limit: None,
        soft_time_limit: None,
    }
}

async fn run(pool: &ProcessPool, task: &str, args: Vec<Value>) -> Outcome {
    timeout(T, async {
        let slot = pool.acquire().await;
        slot.run(job(task, args)).await
    })
    .await
    .expect("job timed out")
}

async fn start(cfg: &WorkerConfig) -> ProcessPool {
    timeout(T, ProcessPool::start(cfg))
        .await
        .expect("start timed out")
        .expect("pool starts")
}

/// [pid, peak RSS KiB] of the worker that ran the job.
async fn procinfo(pool: &ProcessPool) -> (u64, u64) {
    let out = run(pool, "procinfo", vec![]).await;
    assert_eq!(out.state, OutcomeState::Success, "{out:?}");
    (
        out.result[0].as_u64().unwrap(),
        out.result[1].as_u64().unwrap(),
    )
}

fn alive(pid: u64) -> bool {
    // SAFETY: signal 0 only checks that the process exists.
    unsafe { libc::kill(pid as libc::pid_t, 0) == 0 }
}

async fn stop(pool: ProcessPool) {
    let pids: Vec<u64> = pool.workers().iter().map(|w| w.pid as u64).collect();
    timeout(T, pool.shutdown(Some(Duration::from_secs(20))))
        .await
        .expect("shutdown timed out");
    for pid in pids {
        assert!(!alive(pid), "worker {pid} outlived shutdown");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pool_starts_and_reports_tasks() {
    let Some(cfg) = config(2, 2) else { return };
    let pool = start(&cfg).await;
    assert!(pool.registered().contains("sampleapp.tasks.add"));
    assert!(pool.registered().contains("sampleapp.tasks.whoami"));
    // Both processes come up, forked from one zygote (not from us).
    let workers = timeout(T, async {
        loop {
            let w = pool.workers();
            if w.len() == 2 {
                return w;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("two workers connect");
    assert_eq!(
        workers.iter().map(|w| w.worker_id).collect::<Vec<_>>(),
        [0, 1]
    );
    let parents: Vec<u32> = workers.iter().map(|w| ppid(w.pid)).collect();
    assert_eq!(parents[0], parents[1]);
    assert_ne!(parents[0], std::process::id());
    let out = run(&pool, "add", vec![json!(1), json!(2)]).await;
    assert_eq!(out.result, json!(3));
    stop(pool).await;
}

fn ppid(pid: u32) -> u32 {
    let out = std::process::Command::new("ps")
        .args(["-o", "ppid=", "-p", &pid.to_string()])
        .output()
        .expect("run ps");
    String::from_utf8_lossy(&out.stdout).trim().parse().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runs_job() {
    let Some(cfg) = config(1, 2) else { return };
    let pool = start(&cfg).await;
    let out = run(&pool, "add", vec![json!(2), json!(3)]).await;
    assert_eq!(out.state, OutcomeState::Success, "{out:?}");
    assert_eq!(out.result, json!(5));
    assert_eq!(out.exception, None);
    let out = run(&pool, "boom", vec![json!("bad")]).await;
    assert_eq!(out.state, OutcomeState::Failure);
    let exc = out.exception.unwrap();
    assert_eq!(
        (exc.exc_type.as_str(), exc.exc_module.as_str()),
        ("ValueError", "builtins")
    );
    assert_eq!(exc.exc_message, vec![json!("bad")]);
    assert!(out.traceback.unwrap().contains("ValueError"));
    stop(pool).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_death_fails_all_in_flight_and_recovers() {
    let Some(cfg) = config(1, 2) else { return };
    let pool = start(&cfg).await;
    let (pid, _) = procinfo(&pool).await;
    let (sleeper, dier) = tokio::join!(
        run(&pool, "sleep_for", vec![json!(2)]),
        run(&pool, "die", vec![])
    );
    for out in [&sleeper, &dier] {
        assert_eq!(out.state, OutcomeState::Failure, "{out:?}");
        let exc = out.exception.as_ref().unwrap();
        assert_eq!(exc.exc_type, "WorkerLostError");
        assert_eq!(exc.exc_module, "billiard.exceptions");
        assert_eq!(
            exc.exc_message,
            vec![json!("Worker exited prematurely: exitcode 1.")]
        );
    }
    let out = run(&pool, "add", vec![json!(1), json!(1)]).await;
    assert_eq!(out.result, json!(2), "{out:?}");
    let (new_pid, _) = procinfo(&pool).await;
    assert_ne!(new_pid, pid);
    stop(pool).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn killed_worker_reports_signal() {
    let Some(cfg) = config(1, 1) else { return };
    let pool = start(&cfg).await;
    let (pid, _) = procinfo(&pool).await;
    let sleeper = tokio::spawn({
        let slot = timeout(T, pool.acquire()).await.unwrap();
        async move { slot.run(job("sleep_for", vec![json!(5)])).await }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    // SAFETY: plain kill(2) of the worker we just started.
    unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
    let out = timeout(T, sleeper).await.unwrap().unwrap();
    let exc = out.exception.unwrap();
    assert_eq!(exc.exc_type, "WorkerLostError");
    assert_eq!(
        exc.exc_message,
        vec![json!("Worker exited prematurely: signal 9 (SIGKILL).")]
    );
    assert_ne!(procinfo(&pool).await.0, pid);
    stop(pool).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_guard_drains_and_reforks() {
    // Baseline peak RSS of a fresh worker, measured on a pool without a limit.
    let Some(cfg) = config(1, 1) else { return };
    let pool = start(&cfg).await;
    let (_, baseline) = procinfo(&pool).await;
    stop(pool).await;

    let mut cfg = cfg;
    cfg.max_memory_per_child_kib = Some(baseline + 50 * 1024);
    let pool = start(&cfg).await;
    assert_eq!(pool.memory_limit_kib(), cfg.max_memory_per_child_kib);
    let (pid, _) = procinfo(&pool).await;
    assert_eq!(
        procinfo(&pool).await.0,
        pid,
        "small jobs don't trip the guard"
    );
    let out = run(&pool, "hog", vec![json!(100)]).await;
    assert_eq!(out.state, OutcomeState::Success, "{out:?}");
    assert_eq!(out.result, json!(100));
    let (next, _) = procinfo(&pool).await;
    assert_ne!(next, pid, "the hog's worker was drained and re-forked");
    assert!(!alive(pid) || wait_dead(pid).await);
    stop(pool).await;
}

async fn wait_dead(pid: u64) -> bool {
    for _ in 0..100 {
        if !alive(pid) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn max_tasks_per_child_reforks() {
    let Some(mut cfg) = config(1, 1) else { return };
    cfg.max_tasks_per_child = Some(2);
    let pool = start(&cfg).await;
    let (a, _) = procinfo(&pool).await;
    let (b, _) = procinfo(&pool).await;
    let (c, _) = procinfo(&pool).await;
    assert_eq!(a, b);
    assert_ne!(b, c);
    stop(pool).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spawn_start_method_works() {
    let Some(mut cfg) = config(1, 2) else { return };
    cfg.start_method = StartMethod::Spawn;
    let pool = start(&cfg).await;
    assert!(pool.registered().contains("sampleapp.tasks.add"));
    let out = run(&pool, "add", vec![json!(2), json!(3)]).await;
    assert_eq!(out.result, json!(5), "{out:?}");
    // A spawned worker that dies is replaced too.
    let out = run(&pool, "die", vec![]).await;
    assert_eq!(out.exception.unwrap().exc_type, "WorkerLostError");
    let out = run(&pool, "add", vec![json!(1), json!(2)]).await;
    assert_eq!(out.result, json!(3), "{out:?}");
    stop(pool).await;
}

/// A worker that never says hello (here: its first launch hangs) is killed at
/// the launch deadline and relaunched, instead of holding its slot forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stuck_launch_is_killed_and_relaunched() {
    let Some(mut cfg) = config(2, 1) else { return };
    let dir = std::env::temp_dir().join(format!("burmese-stuck-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let marker = dir.join("stuck-pid");
    let _ = std::fs::remove_file(&marker);
    let wrapper = dir.join("python");
    // Worker 1's first process records its pid and hangs; everything else is
    // the real interpreter.
    std::fs::write(
        &wrapper,
        format!(
            "#!/bin/sh\ncase \" $* \" in *\" --worker-id 1 \"*)\n  if [ ! -e '{m}' ]; then \
             echo $$ > '{m}'; exec sleep 600; fi;;\nesac\nexec '{py}' \"$@\"\n",
            m = marker.display(),
            py = cfg.python.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(
        &wrapper,
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    cfg.python = wrapper;
    cfg.start_method = StartMethod::Spawn;
    cfg.launch_timeout = Some(Duration::from_secs(5));
    let pool = start(&cfg).await;
    timeout(T, async {
        while pool.workers().len() < 2 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("worker 1 is relaunched after its stuck launch");
    let stuck: u64 = std::fs::read_to_string(&marker)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(wait_dead(stuck).await, "the stuck process was killed");
    stop(pool).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bad_app_fails_start() {
    let Some(mut cfg) = config(1, 1) else { return };
    cfg.app = "no_such_app".into();
    let err = match timeout(T, ProcessPool::start(&cfg)).await.unwrap() {
        Ok(_) => panic!("start should fail"),
        Err(e) => e,
    };
    assert!(matches!(err, PoolError::Start(_)), "{err:?}");
    let msg = err.to_string();
    assert!(msg.contains("no_such_app"), "{msg}");
    assert!(msg.contains("Error"), "names the import error: {msg}");
    if std::env::var_os("BURMESE_SHOW_START_ERROR").is_some() {
        eprintln!("{msg}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fatal_exception_replaces_worker() {
    // R11: SystemExit escaping a task fails it, and the worker is replaced.
    let Some(cfg) = config(1, 1) else { return };
    let pool = start(&cfg).await;
    let (pid, _) = procinfo(&pool).await;
    let out = run(&pool, "sys_exit", vec![json!(3)]).await;
    assert_eq!(out.state, OutcomeState::Failure);
    let exc = out.exception.unwrap();
    assert_eq!(
        (exc.exc_type.as_str(), exc.exc_module.as_str()),
        ("SystemExit", "builtins")
    );
    assert_ne!(procinfo(&pool).await.0, pid);
    stop(pool).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zygote_death_restarts_zygote() {
    let Some(cfg) = config(1, 1) else { return };
    let pool = start(&cfg).await;
    let (pid, _) = procinfo(&pool).await;
    let zygote = ppid(pid as u32);
    // SAFETY: plain kill(2) of the zygote we started.
    unsafe { libc::kill(zygote as libc::pid_t, libc::SIGKILL) };
    assert!(wait_dead(zygote as u64).await);
    // The orphaned worker keeps serving.
    assert_eq!(procinfo(&pool).await.0, pid);
    // When it dies (its exit status is unknowable now), a new zygote forks
    // its replacement. Wait for the pool to notice before sending more work:
    // a job sent to the dead worker in the meantime is (rightly) lost.
    unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
    timeout(T, async {
        while pool.workers().iter().any(|w| w.pid as u64 == pid) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the pool notices the dead worker");
    let (next, _) = procinfo(&pool).await;
    assert_ne!(next, pid);
    let new_zygote = ppid(next as u32);
    assert_ne!(new_zygote, zygote);
    assert_ne!(new_zygote, std::process::id());
    stop(pool).await;
    assert!(
        wait_dead(new_zygote as u64).await,
        "zygote outlived shutdown"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn print_heavy_task_does_not_stall() {
    // Child stdout/stderr are pipes here; the pool must keep draining them.
    let Some(cfg) = config(1, 2) else { return };
    let pool = start(&cfg).await;
    let out = run(&pool, "noisy", vec![]).await;
    assert_eq!(out.result, json!("quiet"), "{out:?}");
    let out = run(&pool, "add", vec![json!(2), json!(2)]).await;
    assert_eq!(out.result, json!(4), "{out:?}");
    stop(pool).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kill_fails_in_flight_jobs_now() {
    let Some(cfg) = config(1, 1) else { return };
    let pool = start(&cfg).await;
    let slot = timeout(T, pool.acquire()).await.unwrap();
    let sleeper = tokio::spawn(slot.run(job("sleep_for", vec![json!(30)])));
    timeout(T, async {
        while pool.workers().first().is_none_or(|w| w.in_flight == 0) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let pid = pool.workers()[0].pid as u64;
    pool.kill();
    let out = timeout(Duration::from_secs(2), sleeper)
        .await
        .expect("kill resolves in-flight jobs")
        .unwrap();
    assert_eq!(out.exception.unwrap().exc_type, "WorkerLostError");
    assert!(wait_dead(pid).await, "worker outlived kill");
    drop(pool);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrency_bounds_in_flight() {
    // 2 processes x 2 threads, but c = 3: a fourth job waits.
    let Some(mut cfg) = config(2, 2) else { return };
    cfg.sizing.concurrency = 3;
    let pool = start(&cfg).await;
    let mut slots = Vec::new();
    for _ in 0..3 {
        slots.push(timeout(T, pool.acquire()).await.unwrap());
    }
    assert!(
        timeout(Duration::from_millis(300), pool.acquire())
            .await
            .is_err(),
        "a fourth slot must wait"
    );
    drop(slots.pop()); // releasing an unused slot frees capacity
    let slot = timeout(T, pool.acquire()).await.unwrap();
    let out = timeout(T, slot.run(job("add", vec![json!(1), json!(1)])))
        .await
        .unwrap();
    assert_eq!(out.result, json!(2));
    drop(slots);
    stop(pool).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pool_exposes_task_options() {
    for method in [StartMethod::Fork, StartMethod::Spawn] {
        let Some(mut cfg) = config(1, 1) else { return };
        cfg.start_method = method;
        let pool = start(&cfg).await;
        let late = pool.options("sampleapp.tasks.late_dies_once");
        assert!(
            late.acks_late && late.reject_on_worker_lost,
            "{method:?}: {late:?}"
        );
        assert_eq!(
            pool.options("sampleapp.tasks.rate_limited").rate_limit,
            Some(1.0)
        );
        assert_eq!(pool.options("nope"), TaskOptions::default());
        stop(pool).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hard_limit_kills_and_reports_time_limit_exceeded() {
    let Some(cfg) = config(1, 2) else { return };
    let pool = start(&cfg).await;
    let limited = Job {
        time_limit: Some(1.0),
        ..job("sleep_for", vec![json!(30)])
    };
    let sibling = job("sleep_for", vec![json!(30)]);
    let started = std::time::Instant::now();
    let (a, b) = timeout(T, async {
        let (sa, sb) = (pool.acquire().await, pool.acquire().await);
        tokio::join!(sa.run(limited), sb.run(sibling))
    })
    .await
    .expect("jobs timed out");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
    let exc = a.exception.unwrap();
    assert_eq!(exc.exc_type, "TimeLimitExceeded");
    assert_eq!(exc.exc_message, vec![json!(1.0)]);
    assert_eq!(b.exception.unwrap().exc_type, "WorkerLostError");
    // The killed worker was replaced.
    assert_eq!(
        run(&pool, "add", vec![json!(1), json!(2)]).await.result,
        json!(3)
    );
    stop(pool).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hard_limit_timer_is_disarmed_by_done() {
    let Some(cfg) = config(1, 1) else { return };
    let pool = start(&cfg).await;
    let quick = Job {
        time_limit: Some(0.5),
        ..job("add", vec![json!(1), json!(1)])
    };
    let out = timeout(T, async { pool.acquire().await.run(quick).await })
        .await
        .unwrap();
    assert_eq!(out.state, OutcomeState::Success);
    let pid = pool.workers()[0].pid;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(alive(pid as u64));
    assert_eq!(pool.workers()[0].pid, pid);
    stop(pool).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hard_limit_timer_ends_with_its_job() {
    // A retry keeps its task id: the first run's limit must not kill the next run.
    let Some(cfg) = config(1, 1) else { return };
    let pool = start(&cfg).await;
    let first = Job {
        time_limit: Some(1.0),
        ..job("add", vec![json!(1), json!(1)])
    };
    let again = Job {
        id: first.id.clone(),
        ..job("sleep_for", vec![json!(2)])
    };
    let out = timeout(T, async { pool.acquire().await.run(first).await })
        .await
        .unwrap();
    assert_eq!(out.state, OutcomeState::Success);
    let out = timeout(T, async { pool.acquire().await.run(again).await })
        .await
        .unwrap();
    assert_eq!(out.state, OutcomeState::Success, "{out:?}");
    stop(pool).await;
}
