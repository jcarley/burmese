//! Integration tests for the Celery result backend and Burmese's task-state store.
//!
//! Needs a Redis at `BURMESE_TEST_REDIS_URL` (default `redis://localhost:6379/15`; `make up`).
//! Every test FLUSHDBs, so tests are serialized with a global mutex. The Celery interop
//! test also needs `BURMESE_PY` (the repo venv python with Celery 5.7; `make test-rust`).
use burmese_core::memory::MemoryStateStore;
use burmese_core::result::{ExceptionInfo, ResultMeta};
use burmese_core::state::{TaskBucket, TaskState};
use burmese_core::traits::{
    ResultBackend, StoreOutcome, TaskEvent, TaskEventKind, TaskRecord, TaskStateStore, WorkerInfo,
    WorkerRegistry,
};
use burmese_redis::{RedisConfig, RedisResultBackend, RedisStateStore};
use chrono::{TimeZone, Utc};
use futures_util::StreamExt;
use redis::AsyncCommands;
use serde_json::{Value, json};
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::{Mutex, MutexGuard};

static SERIAL: Mutex<()> = Mutex::const_new(());

fn redis_url() -> String {
    std::env::var("BURMESE_TEST_REDIS_URL").unwrap_or_else(|_| "redis://localhost:6379/15".into())
}

fn cfg() -> RedisConfig {
    RedisConfig {
        url: redis_url(),
        ..RedisConfig::default()
    }
}

fn fixture(rel: &str) -> String {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../burmese-core/tests/fixtures/celery-5.7")
        .join(rel);
    std::fs::read_to_string(&p).unwrap_or_else(|e| panic!("{}: {e}", p.display()))
}

async fn raw_conn() -> redis::aio::MultiplexedConnection {
    redis::Client::open(redis_url())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap()
}

async fn setup() -> (MutexGuard<'static, ()>, redis::aio::MultiplexedConnection) {
    let guard = SERIAL.lock().await;
    let mut c = raw_conn().await;
    let _: () = redis::cmd("FLUSHDB").query_async(&mut c).await.unwrap();
    (guard, c)
}

fn key(id: &str) -> String {
    format!("celery-task-meta-{id}")
}

fn exc(ty: &str, msg: &str) -> ExceptionInfo {
    ExceptionInfo {
        exc_type: ty.into(),
        exc_message: vec![json!(msg)],
        exc_module: "builtins".into(),
    }
}

#[tokio::test]
async fn store_sets_ttl_and_publishes() {
    let (_g, mut c) = setup().await;
    let backend = RedisResultBackend::connect(cfg()).await.unwrap();

    let client = redis::Client::open(redis_url()).unwrap();
    let mut pubsub = client.get_async_pubsub().await.unwrap();
    pubsub.subscribe(key("abc")).await.unwrap();
    let mut messages = pubsub.on_message();

    let meta = ResultMeta::success("abc".into(), json!(5), Utc::now());
    assert_eq!(backend.store(&meta).await.unwrap(), StoreOutcome::Stored);

    let msg = tokio::time::timeout(Duration::from_secs(2), messages.next())
        .await
        .expect("published in time")
        .expect("message");
    let payload: String = msg.get_payload().unwrap();
    let published: Value = serde_json::from_str(&payload).unwrap();
    assert_eq!(published, meta.to_json());

    let stored: String = c.get(key("abc")).await.unwrap();
    assert_eq!(stored, payload);
    let ttl: i64 = c.ttl(key("abc")).await.unwrap();
    assert!((86000..=86400).contains(&ttl), "ttl {ttl}");

    let got = backend.get("abc").await.unwrap().unwrap();
    assert_eq!(got, meta);
    assert!(backend.get("missing").await.unwrap().is_none());
}

#[tokio::test]
async fn store_without_expiry_has_no_ttl() {
    let (_g, mut c) = setup().await;
    let backend = RedisResultBackend::connect(RedisConfig {
        result_expires: None,
        ..cfg()
    })
    .await
    .unwrap();
    let meta = ResultMeta::success("noexp".into(), json!(1), Utc::now());
    backend.store(&meta).await.unwrap();
    let ttl: i64 = c.ttl(key("noexp")).await.unwrap();
    assert_eq!(ttl, -1);
}

#[tokio::test]
async fn success_not_overwritten() {
    let (_g, mut c) = setup().await;
    let backend = RedisResultBackend::connect(cfg()).await.unwrap();
    let ok = ResultMeta::success("a".into(), json!(5), Utc::now());
    assert_eq!(backend.store(&ok).await.unwrap(), StoreOutcome::Stored);
    let before: String = c.get(key("a")).await.unwrap();

    let rev = ResultMeta::revoked("a".into(), Utc::now());
    assert_eq!(
        backend.store(&rev).await.unwrap(),
        StoreOutcome::SkippedAlreadySucceeded
    );
    let after: String = c.get(key("a")).await.unwrap();
    assert_eq!(before, after);

    // A non-success result may be overwritten.
    let retry = ResultMeta::retry("b".into(), exc("ValueError", "x"), None);
    backend.store(&retry).await.unwrap();
    let ok_b = ResultMeta::success("b".into(), json!(1), Utc::now());
    assert_eq!(backend.store(&ok_b).await.unwrap(), StoreOutcome::Stored);
    assert_eq!(
        backend.get("b").await.unwrap().unwrap().status,
        TaskState::Success
    );
}

#[tokio::test]
async fn stored_json_matches_fixture_shape() {
    let (_g, mut c) = setup().await;
    let backend = RedisResultBackend::connect(cfg()).await.unwrap();
    let fx: Value = serde_json::from_str(&fixture("results/add.json")).unwrap();
    let meta = ResultMeta::from_json(&fx).unwrap();
    backend.store(&meta).await.unwrap();

    let raw: String = c.get(key(&meta.task_id)).await.unwrap();
    let stored: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(ResultMeta::from_json(&stored).unwrap(), meta);
    let keys = |v: &Value| {
        v.as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
    };
    assert_eq!(keys(&stored), keys(&fx));
}

const ASYNC_RESULT: &str = r#"
import sys, django
django.setup()
from celery_peer.celery import app
from celery.result import AsyncResult
r = AsyncResult(sys.argv[1], app=app)
try:
    print("OK", r.get(timeout=5))
except Exception as e:
    print("RAISED", type(e).__name__, e)
"#;

async fn celery_get(py: &str, id: &str) -> String {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testapps/django_app");
    let out = tokio::process::Command::new(py)
        .arg("-c")
        .arg(ASYNC_RESULT)
        .arg(id)
        .current_dir(dir)
        .env("DJANGO_SETTINGS_MODULE", "proj.settings")
        .env("BURMESE_TEST_REDIS_URL", redis_url())
        .output()
        .await
        .expect("run BURMESE_PY");
    assert!(
        out.status.success(),
        "celery helper failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[tokio::test]
async fn celery_asyncresult_reads_burmese_result() {
    let Ok(py) = std::env::var("BURMESE_PY") else {
        eprintln!("skipping celery_asyncresult_reads_burmese_result: BURMESE_PY is not set");
        return;
    };
    let (_g, _c) = setup().await;
    let backend = RedisResultBackend::connect(cfg()).await.unwrap();

    let ok = ResultMeta::success(
        "11111111-0000-4000-8000-000000000001".into(),
        json!(5),
        Utc::now(),
    );
    backend.store(&ok).await.unwrap();
    assert_eq!(celery_get(&py, &ok.task_id).await, "OK 5");

    let fail = ResultMeta::failure(
        "11111111-0000-4000-8000-000000000002".into(),
        exc("ValueError", "kaboom"),
        Some("Traceback...".into()),
        Utc::now(),
    );
    backend.store(&fail).await.unwrap();
    assert_eq!(
        celery_get(&py, &fail.task_id).await,
        "RAISED ValueError kaboom"
    );
}

// ---- task-state store ----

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
async fn state_store_roundtrip_and_ttl() {
    let (_g, mut c) = setup().await;
    let s = RedisStateStore::connect(cfg()).await.unwrap();
    assert!(s.get("a").await.unwrap().is_none());

    let at = Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap();
    s.record(&TaskEvent {
        at,
        ..ev("a", TaskEventKind::Received)
    })
    .await
    .unwrap();
    s.record(&ev("a", TaskEventKind::Started)).await.unwrap();
    s.record(&TaskEvent {
        result_repr: Some("5".into()),
        ..ev("a", TaskEventKind::Succeeded)
    })
    .await
    .unwrap();
    let r = s.get("a").await.unwrap().unwrap();
    assert_eq!(r.task_id, "a");
    assert_eq!(r.state, TaskState::Success);
    assert_eq!(r.received_at, Some(at));
    assert!(r.started_at.is_some() && r.finished_at.is_some());
    assert_eq!(r.result_repr.as_deref(), Some("5"));
    assert_eq!(r.name.as_deref(), Some("t.add"));
    assert_eq!(r.args_repr.as_deref(), Some("(2, 3)"));

    let ttl: i64 = c.ttl("burmese:task:a").await.unwrap();
    let day = 24 * 3600;
    assert!((day - 100..=day).contains(&ttl), "ttl {ttl}");
    let score: Option<f64> = c.zscore("burmese:tasks", "a").await.unwrap();
    assert!(score.is_some());

    // Failure keeps the exception as structured data.
    let e = exc("ValueError", "kaboom");
    s.record(&TaskEvent {
        exception: Some(e.clone()),
        traceback: Some("tb".into()),
        ..ev("b", TaskEventKind::Failed)
    })
    .await
    .unwrap();
    let r = s.get("b").await.unwrap().unwrap();
    assert_eq!(r.state, TaskState::Failure);
    assert_eq!(r.exception, Some(e));
    assert_eq!(r.traceback.as_deref(), Some("tb"));
}

#[tokio::test]
async fn state_store_trims_old_index_entries() {
    let (_g, mut c) = setup().await;
    let s = RedisStateStore::connect(cfg()).await.unwrap();
    let _: () = c.zadd("burmese:tasks", "ancient", 1000.0).await.unwrap();
    s.record(&ev("fresh", TaskEventKind::Received))
        .await
        .unwrap();
    let members: Vec<String> = c.zrange("burmese:tasks", 0, -1).await.unwrap();
    assert_eq!(members, vec!["fresh".to_string()]);
}

#[tokio::test]
async fn bucket_sets_follow_the_record_and_are_trimmed() {
    let (_g, mut c) = setup().await;
    let s = RedisStateStore::connect(cfg()).await.unwrap();
    let in_set = |c: &mut redis::aio::MultiplexedConnection, b: &str| {
        let key = format!("burmese:tasks:{b}");
        let mut c = c.clone();
        async move {
            let m: Vec<String> = c.zrange(key, 0, -1).await.unwrap();
            m
        }
    };
    s.record(&ev("a", TaskEventKind::Received)).await.unwrap();
    assert_eq!(in_set(&mut c, "RUNNING").await, vec!["a".to_string()]);
    s.record(&ev("a", TaskEventKind::Succeeded)).await.unwrap();
    assert!(in_set(&mut c, "RUNNING").await.is_empty());
    assert_eq!(in_set(&mut c, "SUCCESS").await, vec!["a".to_string()]);

    // Expired entries go on the next write, and on a read.
    let _: () = c
        .zadd("burmese:tasks:FAILURE", "ancient", 1000.0)
        .await
        .unwrap();
    s.record(&ev("b", TaskEventKind::Received)).await.unwrap();
    assert!(in_set(&mut c, "FAILURE").await.is_empty());
    let _: () = c
        .zadd("burmese:tasks:FAILURE", "ancient", 1000.0)
        .await
        .unwrap();
    let (n, page) = s.list(Some(TaskBucket::Failure), 0, 50).await.unwrap();
    assert_eq!((n, page.len()), (0, 0));
    assert!(in_set(&mut c, "FAILURE").await.is_empty());

    // An index entry whose hash is gone (expired) is left out of the page.
    let now = Utc::now().timestamp_millis() as f64;
    let _: () = c.zadd("burmese:tasks:SUCCESS", "gone", now).await.unwrap();
    let (n, page) = s.list(Some(TaskBucket::Success), 0, 50).await.unwrap();
    assert_eq!(n, 2);
    assert_eq!(
        page.iter().map(|r| r.task_id.as_str()).collect::<Vec<_>>(),
        ["a"]
    );

    // A stale entry (left by a worker without bucket sets) is not shown.
    let _: () = c.zadd("burmese:tasks:RUNNING", "a", now).await.unwrap();
    let (_, page) = s.list(Some(TaskBucket::Running), 0, 50).await.unwrap();
    assert!(page.iter().all(|r| r.task_id != "a"));
}

#[tokio::test]
async fn state_store_merges_lifecycle() {
    let (_g, _c) = setup().await;
    let s = RedisStateStore::connect(cfg()).await.unwrap();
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
    let (_g, _c) = setup().await;
    let s = RedisStateStore::connect(cfg()).await.unwrap();
    s.record(&ev("a", TaskEventKind::Received)).await.unwrap();
    s.record(&ev("a", TaskEventKind::Retried)).await.unwrap();
    s.record(&ev("a", TaskEventKind::Received)).await.unwrap();
    let r = s.get("a").await.unwrap().unwrap();
    assert_eq!(r.state, TaskState::Received);
    assert_eq!(r.retries, 1);
}

/// The Redis Lua merge must equal `MemoryStateStore` for the same event sequences.
#[tokio::test]
async fn state_store_matches_memory_store() {
    use TaskEventKind::*;
    let (_g, _c) = setup().await;
    let redis_store = RedisStateStore::connect(cfg()).await.unwrap();
    let mem = MemoryStateStore::new();

    let t0 = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let at = |n: i64| t0 + chrono::Duration::seconds(n);
    let full = |id: &str, kind, n| TaskEvent {
        at: at(n),
        ..ev(id, kind)
    };
    let sparse = |id: &str, kind, n| TaskEvent {
        name: None,
        queue: None,
        worker: None,
        args_repr: None,
        kwargs_repr: None,
        retries: None,
        at: at(n),
        ..ev(id, kind)
    };
    let failed = |id: &str, n| TaskEvent {
        exception: Some(exc("ValueError", "boom")),
        traceback: Some("tb".into()),
        envelope: Some(json!({"headers": {"id": id}, "body": "W10="})),
        ..full(id, Failed, n)
    };
    let seqs: Vec<(&str, Vec<TaskEvent>)> = vec![
        (
            "full",
            vec![
                full("full", Received, 1),
                full("full", Started, 2),
                TaskEvent {
                    result_repr: Some("5".into()),
                    ..full("full", Succeeded, 3)
                },
            ],
        ),
        (
            "retry",
            vec![
                full("retry", Received, 1),
                full("retry", Started, 2),
                TaskEvent {
                    exception: Some(exc("E", "r")),
                    traceback: Some("t".into()),
                    ..full("retry", Retried, 3)
                },
                full("retry", Received, 4),
                TaskEvent {
                    retries: Some(1),
                    ..sparse("retry", Started, 5)
                },
                failed("retry", 6),
            ],
        ),
        (
            "sparse",
            vec![
                full("sparse", Received, 1),
                sparse("sparse", Received, 2),
                sparse("sparse", Started, 3),
                sparse("sparse", Revoked, 4),
            ],
        ),
        ("lonely_fail", vec![failed("lonely_fail", 1)]),
        (
            "retries_max",
            vec![
                TaskEvent {
                    retries: Some(3),
                    ..full("retries_max", Received, 1)
                },
                TaskEvent {
                    retries: Some(1),
                    ..full("retries_max", Received, 2)
                },
                sparse("retries_max", Retried, 9),
            ],
        ),
        (
            // The retry copy is received before the original's Retried.
            "retry_reordered",
            vec![
                full("retry_reordered", Received, 1),
                full("retry_reordered", Started, 2),
                TaskEvent {
                    retries: Some(1),
                    ..full("retry_reordered", Received, 3)
                },
                full("retry_reordered", Retried, 4),
            ],
        ),
        (
            // Held until its ETA, then run.
            "held",
            vec![
                TaskEvent {
                    eta: Some(at(60)),
                    ..full("held", Received, 1)
                },
                full("held", Started, 60),
            ],
        ),
        (
            // A retry waiting out its countdown.
            "retry_wait",
            vec![
                full("retry_wait", Received, 1),
                full("retry_wait", Retried, 2),
                TaskEvent {
                    retries: Some(1),
                    eta: Some(at(30)),
                    ..full("retry_wait", Received, 3)
                },
            ],
        ),
        (
            "queued_first",
            vec![
                TaskEvent {
                    eta: Some(at(9)),
                    ..full("queued_first", Queued, 1)
                },
                full("queued_first", Received, 2),
            ],
        ),
        (
            "queued_late",
            vec![
                full("queued_late", Received, 1),
                full("queued_late", Started, 2),
                full("queued_late", Queued, 3),
            ],
        ),
        (
            // countdown=0: the next attempt succeeds before this one's Retried.
            "late_retried",
            vec![
                full("late_retried", Received, 1),
                full("late_retried", Started, 2),
                TaskEvent {
                    retries: Some(1),
                    ..full("late_retried", Received, 3)
                },
                TaskEvent {
                    retries: Some(1),
                    ..full("late_retried", Started, 4)
                },
                TaskEvent {
                    retries: Some(1),
                    result_repr: Some("5".into()),
                    ..full("late_retried", Succeeded, 5)
                },
                TaskEvent {
                    exception: Some(exc("Retry", "r")),
                    traceback: Some("t".into()),
                    ..full("late_retried", Retried, 6)
                },
            ],
        ),
    ];
    for (id, events) in &seqs {
        for e in events {
            redis_store.record(e).await.unwrap();
            mem.record(e).await.unwrap();
            let (r, m) = (
                redis_store.get(id).await.unwrap().unwrap(),
                mem.get(id).await.unwrap().unwrap(),
            );
            assert_eq!(
                format!("{r:?}"),
                format!("{m:?}"),
                "{id} after {:?}",
                e.kind
            );
        }
    }
    // Same buckets (ids sorted: both stores order by last update, but Redis
    // in ms, so events in the same ms may tie).
    for b in std::iter::once(None).chain(TaskBucket::ALL.map(Some)) {
        let ids = |(n, rs): (usize, Vec<TaskRecord>)| {
            let mut ids: Vec<String> = rs.into_iter().map(|r| r.task_id).collect();
            ids.sort();
            (n, ids)
        };
        assert_eq!(
            ids(redis_store.list(b, 0, 100).await.unwrap()),
            ids(mem.list(b, 0, 100).await.unwrap()),
            "{b:?}"
        );
    }
    let page = |b| redis_store.list(Some(b), 0, 100);
    assert_eq!(page(TaskBucket::Retry).await.unwrap().0, 2);
    assert_eq!(page(TaskBucket::Running).await.unwrap().0, 4);
    let r = redis_store.get("retry_reordered").await.unwrap().unwrap();
    assert_eq!((r.state, r.retries), (TaskState::Received, 1));
    let r = redis_store.get("late_retried").await.unwrap().unwrap();
    assert_eq!((r.state, r.retries), (TaskState::Success, 1));
    assert_eq!(r.result_repr.as_deref(), Some("5"));
    assert_eq!(r.finished_at, Some(at(5)));
}

async fn bucket_has(c: &mut redis::aio::MultiplexedConnection, bucket: &str, id: &str) -> bool {
    let score: Option<f64> = c
        .zscore(format!("burmese:tasks:{bucket}"), id)
        .await
        .unwrap();
    score.is_some()
}

#[tokio::test]
async fn retry_claim_moves_failure_to_pending_once_and_back() {
    let (_g, mut c) = setup().await;
    let s = RedisStateStore::connect(cfg()).await.unwrap();
    let mem = MemoryStateStore::new();
    let envelope = json!({"headers": {"id": "a", "timelimit": [null, null]}, "args": []});
    for e in [
        ev("a", TaskEventKind::Received),
        TaskEvent {
            envelope: Some(envelope.clone()),
            ..ev("a", TaskEventKind::Failed)
        },
    ] {
        s.record(&e).await.unwrap();
        mem.record(&e).await.unwrap();
    }
    s.record(&ev("bare", TaskEventKind::Failed)).await.unwrap();
    assert!(s.get("a").await.unwrap().unwrap().has_envelope);
    assert!(s.claim_retry("bare").await.unwrap().is_none());
    assert!(s.claim_retry("nope").await.unwrap().is_none());

    let claim = s.claim_retry("a").await.unwrap().unwrap();
    mem.claim_retry("a").await.unwrap();
    // Byte-exact: empty arrays survive (cjson would turn them into {}).
    assert_eq!(
        (claim.queue.as_str(), &claim.envelope),
        ("celery", &envelope)
    );
    assert!(s.claim_retry("a").await.unwrap().is_none(), "claimed once");
    assert!(!bucket_has(&mut c, "FAILURE", "a").await);
    assert!(bucket_has(&mut c, "PENDING", "a").await);
    let (r, m) = (
        s.get("a").await.unwrap().unwrap(),
        mem.get("a").await.unwrap().unwrap(),
    );
    assert_eq!(format!("{r:?}"), format!("{m:?}"));
    assert_eq!(r.state, TaskState::Pending);

    s.unclaim_retry("a").await.unwrap();
    assert_eq!(s.get("a").await.unwrap().unwrap().state, TaskState::Failure);
    assert!(bucket_has(&mut c, "FAILURE", "a").await);
    assert!(!bucket_has(&mut c, "PENDING", "a").await);
}

#[tokio::test]
async fn delete_removes_record_and_index_entries() {
    let (_g, mut c) = setup().await;
    let s = RedisStateStore::connect(cfg()).await.unwrap();
    s.record(&ev("a", TaskEventKind::Failed)).await.unwrap();
    assert!(s.delete("a").await.unwrap());
    assert!(!s.delete("a").await.unwrap());
    assert!(s.get("a").await.unwrap().is_none());
    assert!(!bucket_has(&mut c, "FAILURE", "a").await);
    let left: Option<f64> = c.zscore("burmese:tasks", "a").await.unwrap();
    assert!(left.is_none());
}

#[tokio::test]
async fn worker_registry_lists_live_workers() {
    let (_g, _c) = setup().await;
    let s = RedisStateStore::connect(cfg()).await.unwrap();
    let t = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let w = |h: &str| WorkerInfo {
        hostname: h.into(),
        pid: 42,
        concurrency: 16,
        processes: 2,
        threads: 8,
        queues: vec!["celery".into(), "low".into()],
        started_at: t,
        last_seen: t,
    };
    let hour = Duration::from_secs(3600);
    s.heartbeat(&w("b@h"), hour).await.unwrap();
    s.heartbeat(&w("a@h"), hour).await.unwrap();
    s.heartbeat(&w("dying@h"), Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(s.workers().await.unwrap().len(), 3);
    s.deregister("b@h").await.unwrap();
    tokio::time::sleep(Duration::from_millis(1100)).await;
    // The expired heartbeat is gone, as is the deregistered worker.
    assert_eq!(s.workers().await.unwrap(), vec![w("a@h")]);
}

#[tokio::test]
async fn wait_returns_ready_meta_published_later() {
    let (_g, _c) = setup().await;
    let backend = RedisResultBackend::connect(cfg()).await.unwrap();
    let writer = RedisResultBackend::connect(cfg()).await.unwrap();
    let store = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        writer
            .store(&ResultMeta::success("w".into(), json!(1), Utc::now()))
            .await
            .unwrap();
    });
    let got = backend
        .wait("w", Some(Duration::from_secs(5)))
        .await
        .unwrap();
    assert_eq!(got.unwrap().result, json!(1));
    store.await.unwrap();
}

#[tokio::test]
async fn wait_finds_result_stored_before_subscribe() {
    let (_g, _c) = setup().await;
    let backend = RedisResultBackend::connect(cfg()).await.unwrap();
    backend
        .store(&ResultMeta::success("s".into(), json!(2), Utc::now()))
        .await
        .unwrap();
    let got = backend
        .wait("s", Some(Duration::from_millis(500)))
        .await
        .unwrap();
    assert_eq!(got.unwrap().result, json!(2));
}

#[tokio::test]
async fn wait_skips_retry_state() {
    let (_g, _c) = setup().await;
    let backend = RedisResultBackend::connect(cfg()).await.unwrap();
    let writer = RedisResultBackend::connect(cfg()).await.unwrap();
    writer
        .store(&ResultMeta::retry(
            "r".into(),
            exc("RuntimeError", "x"),
            None,
        ))
        .await
        .unwrap();
    let store = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        writer
            .store(&ResultMeta::success("r".into(), json!(3), Utc::now()))
            .await
            .unwrap();
    });
    let got = backend
        .wait("r", Some(Duration::from_secs(5)))
        .await
        .unwrap();
    assert_eq!(got.unwrap().status, TaskState::Success);
    store.await.unwrap();
}

#[tokio::test]
async fn wait_times_out_with_none() {
    let (_g, _c) = setup().await;
    let backend = RedisResultBackend::connect(cfg()).await.unwrap();
    let got = backend
        .wait("t", Some(Duration::from_millis(300)))
        .await
        .unwrap();
    assert!(got.is_none());
}

/// Server-wide count of SUBSCRIBE calls (nothing else subscribes during these tests).
async fn subscribe_calls(c: &mut redis::aio::MultiplexedConnection) -> u64 {
    let info: String = redis::cmd("INFO")
        .arg("commandstats")
        .query_async(c)
        .await
        .unwrap();
    info.lines()
        .find_map(|l| l.strip_prefix("cmdstat_subscribe:calls="))
        .and_then(|rest| rest.split(',').next())
        .map_or(0, |n| n.parse().unwrap())
}

/// A result already stored is read with one GET: no subscription, no new connection.
#[tokio::test]
async fn wait_on_a_ready_result_does_not_subscribe() {
    let (_g, mut c) = setup().await;
    let backend = RedisResultBackend::connect(cfg()).await.unwrap();
    backend
        .store(&ResultMeta::success("ready".into(), json!(1), Utc::now()))
        .await
        .unwrap();
    let before = subscribe_calls(&mut c).await;
    let got = backend.wait("ready", Some(Duration::from_secs(1))).await;
    assert_eq!(got.unwrap().unwrap().result, json!(1));
    assert_eq!(subscribe_calls(&mut c).await, before);
}

/// Kills the connections in this test DB whose last command was `cmd`.
async fn kill_by_last_cmd(c: &mut redis::aio::MultiplexedConnection, cmd: &str) -> usize {
    let list: String = redis::cmd("CLIENT")
        .arg("LIST")
        .query_async(c)
        .await
        .unwrap();
    let db = redis_url().rsplit('/').next().unwrap().to_owned();
    let mut killed = 0;
    for line in list.lines() {
        let field = |k: &str| {
            line.split(' ')
                .find_map(|f| f.strip_prefix(&format!("{k}=")))
                .unwrap_or("")
                .to_owned()
        };
        if field("db") == db && field("cmd") == cmd {
            let _: () = redis::cmd("CLIENT")
                .arg("KILL")
                .arg("ID")
                .arg(field("id"))
                .query_async(c)
                .await
                .unwrap();
            killed += 1;
        }
    }
    killed
}

/// A dropped subscription (Redis restart, idle timeout) is reopened: the wait
/// still returns the result stored afterwards.
#[tokio::test]
async fn wait_survives_dropped_connections() {
    let (_g, mut c) = setup().await;
    let backend = std::sync::Arc::new(RedisResultBackend::connect(cfg()).await.unwrap());
    let waiter = {
        let backend = backend.clone();
        tokio::spawn(async move { backend.wait("d", Some(Duration::from_secs(10))).await })
    };
    let mut subscribed = false;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let list: String = redis::cmd("CLIENT")
            .arg("LIST")
            .query_async(&mut c)
            .await
            .unwrap();
        if list.contains("cmd=subscribe") {
            subscribed = true;
            break;
        }
    }
    assert!(subscribed, "the wait never subscribed");
    assert_eq!(kill_by_last_cmd(&mut c, "subscribe").await, 1);
    assert_eq!(kill_by_last_cmd(&mut c, "get").await, 1);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let meta = ResultMeta::success("d".into(), json!(7), Utc::now())
        .to_json()
        .to_string();
    let _: () = redis::pipe()
        .cmd("SET")
        .arg(key("d"))
        .arg(&meta)
        .ignore()
        .cmd("PUBLISH")
        .arg(key("d"))
        .arg(&meta)
        .ignore()
        .query_async(&mut c)
        .await
        .unwrap();
    let got = tokio::time::timeout(Duration::from_secs(15), waiter)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.unwrap().unwrap().result, json!(7));
}
