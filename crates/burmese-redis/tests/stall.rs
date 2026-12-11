//! A Redis that stalls (BGSAVE fork, failover, a slow TLS link) for longer than
//! redis-rs's 500 ms default response timeout must not lose or duplicate work.
//!
//! Needs a Redis at `BURMESE_TEST_REDIS_URL` (default `redis://localhost:6379/15`; `make up`).
//! `CLIENT PAUSE` stalls the whole server, so these tests run one at a time and
//! in their own test binary (cargo runs test binaries one after another).
use burmese_core::result::ResultMeta;
use burmese_core::traits::{
    Broker, ResultBackend, StoreOutcome, TaskEvent, TaskEventKind, TaskStateStore,
};
use burmese_redis::{RedisBroker, RedisConfig, RedisResultBackend, RedisStateStore};
use chrono::Utc;
use redis::AsyncCommands;
use serde_json::json;
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::{Mutex, MutexGuard};

static SERIAL: Mutex<()> = Mutex::const_new(());

/// Longer than redis-rs's default 500 ms response + 1 s connect timeouts.
const STALL_MS: u64 = 2000;

fn redis_url() -> String {
    std::env::var("BURMESE_TEST_REDIS_URL").unwrap_or_else(|_| "redis://localhost:6379/15".into())
}

fn cfg() -> RedisConfig {
    RedisConfig {
        url: redis_url(),
        ..RedisConfig::default()
    }
}

fn add_message() -> String {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../burmese-core/tests/fixtures/celery-5.7/messages/add.json");
    std::fs::read_to_string(&p).unwrap_or_else(|e| panic!("{}: {e}", p.display()))
}

async fn raw_conn() -> redis::aio::MultiplexedConnection {
    let cfg = redis::AsyncConnectionConfig::new()
        .set_response_timeout(None)
        .set_connection_timeout(None);
    redis::Client::open(redis_url())
        .unwrap()
        .get_multiplexed_async_connection_with_config(&cfg)
        .await
        .unwrap()
}

async fn setup() -> (MutexGuard<'static, ()>, redis::aio::MultiplexedConnection) {
    let guard = SERIAL.lock().await;
    let mut c = raw_conn().await;
    let _: () = redis::cmd("FLUSHDB").query_async(&mut c).await.unwrap();
    (guard, c)
}

/// Stalls every client for [`STALL_MS`].
async fn stall(c: &mut redis::aio::MultiplexedConnection) {
    let _: () = redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(STALL_MS)
        .arg("ALL")
        .query_async(c)
        .await
        .unwrap();
}

async fn unpause(c: &mut redis::aio::MultiplexedConnection) {
    let _: () = redis::cmd("CLIENT")
        .arg("UNPAUSE")
        .query_async(c)
        .await
        .unwrap();
}

#[tokio::test]
async fn ack_survives_a_stall() {
    let (_g, mut c) = setup().await;
    let broker = RedisBroker::connect(cfg()).await.unwrap();
    let _: () = c.lpush("celery", add_message()).await.unwrap();
    let d = broker
        .receive(&["celery".into()], Duration::from_secs(1))
        .await
        .unwrap()
        .expect("a message");
    stall(&mut c).await;
    broker.ack(&d.tag).await.expect("ack rides over the stall");
    let n: usize = c.hlen("unacked").await.unwrap();
    assert_eq!(n, 0, "acked message must not stay unacked (double run)");
}

#[tokio::test]
async fn receive_survives_a_stall() {
    let (_g, mut c) = setup().await;
    let broker = RedisBroker::connect(cfg()).await.unwrap();
    stall(&mut c).await;
    // Pushed by a client that waits out the pause like everyone else.
    let push = tokio::spawn(async move {
        let mut p = raw_conn().await;
        let _: () = p.lpush("celery", add_message()).await.unwrap();
    });
    let d = broker
        .receive(&["celery".into()], Duration::from_secs(5))
        .await
        .unwrap()
        .expect("the message pushed during the stall");
    push.await.unwrap();
    let n: usize = c.hlen("unacked").await.unwrap();
    assert_eq!(n, 1, "received message is recorded as unacked");
    broker.ack(&d.tag).await.unwrap();
}

#[tokio::test]
async fn result_store_survives_a_stall() {
    let (_g, mut c) = setup().await;
    let backend = RedisResultBackend::connect(cfg()).await.unwrap();
    stall(&mut c).await;
    let meta = ResultMeta::success("stall-1".into(), json!(5), Utc::now());
    assert_eq!(
        backend
            .store(&meta)
            .await
            .expect("store rides over the stall"),
        StoreOutcome::Stored
    );
    let exists: bool = c.exists("celery-task-meta-stall-1").await.unwrap();
    assert!(exists);
}

#[tokio::test]
async fn state_record_survives_a_stall() {
    let (_g, mut c) = setup().await;
    let store = RedisStateStore::connect(cfg()).await.unwrap();
    stall(&mut c).await;
    let ev = TaskEvent {
        task_id: "stall-2".into(),
        kind: TaskEventKind::Received,
        at: Utc::now(),
        name: Some("t.add".into()),
        queue: Some("celery".into()),
        worker: None,
        args_repr: None,
        kwargs_repr: None,
        retries: Some(0),
        eta: None,
        result_repr: None,
        exception: None,
        traceback: None,
        envelope: None,
    };
    store
        .record(&ev)
        .await
        .expect("record rides over the stall");
    assert!(store.get("stall-2").await.unwrap().is_some());
}

/// The configured response timeout is the one in effect (kombu `socket_timeout`).
#[tokio::test]
async fn configured_socket_timeout_applies() {
    let (_g, mut c) = setup().await;
    let backend = RedisResultBackend::connect(RedisConfig {
        socket_timeout: Some(Duration::from_millis(200)),
        ..cfg()
    })
    .await
    .unwrap();
    stall(&mut c).await;
    let meta = ResultMeta::success("stall-3".into(), json!(5), Utc::now());
    let r = backend.store(&meta).await;
    unpause(&mut c).await;
    assert!(r.is_err(), "a 200 ms timeout gives up during a 2 s stall");
}

#[test]
fn defaults_tolerate_multi_second_stalls() {
    let d = RedisConfig::default();
    assert_eq!(d.socket_timeout, Some(Duration::from_secs(10)));
    assert_eq!(d.socket_connect_timeout, Some(Duration::from_secs(5)));
}
