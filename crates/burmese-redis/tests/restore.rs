//! Integration tests for unacked restore and the visibility-timeout sweep.
//!
//! Needs a Redis at `BURMESE_TEST_REDIS_URL` (default `redis://localhost:6379/15`; `make up`).
//! Every test FLUSHDBs, so tests are serialized with a global mutex. The kombu interop
//! test also needs `BURMESE_PY` (a python with kombu 5.7; `make test-rust` sets it).
use burmese_core::traits::{Broker, DeliveryTag};
use burmese_redis::{RedisBroker, RedisConfig};
use redis::AsyncCommands;
use serde_json::Value;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, MutexGuard};

static SERIAL: Mutex<()> = Mutex::const_new(());

fn redis_url() -> String {
    std::env::var("BURMESE_TEST_REDIS_URL").unwrap_or_else(|_| "redis://localhost:6379/15".into())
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

async fn broker() -> RedisBroker {
    RedisBroker::connect(RedisConfig {
        url: redis_url(),
        ..RedisConfig::default()
    })
    .await
    .unwrap()
}

/// Lock, FLUSHDB, and connect a broker.
async fn setup() -> (
    MutexGuard<'static, ()>,
    RedisBroker,
    redis::aio::MultiplexedConnection,
) {
    let guard = SERIAL.lock().await;
    let mut c = raw_conn().await;
    let _: () = redis::cmd("FLUSHDB").query_async(&mut c).await.unwrap();
    (guard, broker().await, c)
}

fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
}

fn celery() -> Vec<String> {
    vec!["celery".to_string()]
}

/// Push `msg` to `list`, receive it (recording it in `unacked`), and return its tag.
async fn receive_one(
    broker: &RedisBroker,
    c: &mut redis::aio::MultiplexedConnection,
    list: &str,
    msg: &str,
) -> DeliveryTag {
    let _: () = c.lpush(list, msg).await.unwrap();
    broker
        .receive(&celery(), Duration::from_secs(1))
        .await
        .unwrap()
        .expect("a delivery")
        .tag
}

async fn make_stale(c: &mut redis::aio::MultiplexedConnection, tag: &DeliveryTag) {
    let _: () = c
        .zadd("unacked_index", &tag.0, now_secs() - 3601.0)
        .await
        .unwrap();
}

async fn assert_unacked_gone(c: &mut redis::aio::MultiplexedConnection) {
    assert_eq!(c.hlen::<_, usize>("unacked").await.unwrap(), 0);
    assert_eq!(c.zcard::<_, usize>("unacked_index").await.unwrap(), 0);
}

/// The original message with kombu's two redelivered flags set.
fn with_redelivered(msg: &str) -> Value {
    let mut v: Value = serde_json::from_str(msg).unwrap();
    v["headers"]["redelivered"] = true.into();
    v["properties"]["delivery_info"]["redelivered"] = true.into();
    v
}

async fn list(c: &mut redis::aio::MultiplexedConnection, key: &str) -> Vec<Value> {
    let items: Vec<String> = c.lrange(key, 0, -1).await.unwrap();
    items
        .iter()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect()
}

#[tokio::test]
async fn stale_unacked_is_restored() {
    let (_g, broker, mut c) = setup().await;
    let add = fixture("messages/add.json");
    let tag = receive_one(&broker, &mut c, "celery", &add).await;
    make_stale(&mut c, &tag).await;

    assert_eq!(broker.restore_visible().await.unwrap(), 1);
    let q = list(&mut c, "celery").await;
    assert_eq!(q.len(), 1);
    assert_eq!(q[0]["headers"]["redelivered"], true);
    assert_eq!(q[0], with_redelivered(&add));
    assert_unacked_gone(&mut c).await;
}

#[tokio::test]
async fn fresh_unacked_is_not_restored() {
    let (_g, broker, mut c) = setup().await;
    let tag = receive_one(&broker, &mut c, "celery", &fixture("messages/add.json")).await;

    assert_eq!(broker.restore_visible().await.unwrap(), 0);
    assert_eq!(c.llen::<_, usize>("celery").await.unwrap(), 0);
    assert!(c.hexists::<_, _, bool>("unacked", &tag.0).await.unwrap());
    assert!(
        c.zscore::<_, _, Option<f64>>("unacked_index", &tag.0)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn held_mutex_skips_sweep() {
    let (_g, broker, mut c) = setup().await;
    let tag = receive_one(&broker, &mut c, "celery", &fixture("messages/add.json")).await;
    make_stale(&mut c, &tag).await;
    let _: () = c
        .set_ex("unacked_mutex", "someone-else", 300)
        .await
        .unwrap();

    assert_eq!(broker.restore_visible().await.unwrap(), 0);
    assert_eq!(c.llen::<_, usize>("celery").await.unwrap(), 0);
    assert_eq!(c.hlen::<_, usize>("unacked").await.unwrap(), 1);
    let held: String = c.get("unacked_mutex").await.unwrap();
    assert_eq!(held, "someone-else", "a foreign mutex must not be released");
}

#[tokio::test]
async fn sweep_releases_its_mutex() {
    let (_g, broker, mut c) = setup().await;
    let tag = receive_one(&broker, &mut c, "celery", &fixture("messages/add.json")).await;
    make_stale(&mut c, &tag).await;
    assert_eq!(broker.restore_visible().await.unwrap(), 1);
    assert!(!c.exists::<_, bool>("unacked_mutex").await.unwrap());
}

#[tokio::test]
async fn sweep_restores_at_most_ten_per_run() {
    let (_g, broker, mut c) = setup().await;
    let add = fixture("messages/add.json");
    let mut tags = Vec::new();
    for i in 0..12 {
        let mut v: Value = serde_json::from_str(&add).unwrap();
        v["properties"]["delivery_tag"] = format!("tag-{i}").into();
        tags.push(receive_one(&broker, &mut c, "celery", &v.to_string()).await);
    }
    for t in &tags {
        make_stale(&mut c, t).await;
    }
    assert_eq!(broker.restore_visible().await.unwrap(), 10);
    assert_eq!(c.llen::<_, usize>("celery").await.unwrap(), 10);
    assert_eq!(c.hlen::<_, usize>("unacked").await.unwrap(), 2);
    assert_eq!(broker.restore_visible().await.unwrap(), 2);
    assert_unacked_gone(&mut c).await;
}

#[tokio::test]
async fn restore_preserves_priority_list() {
    let (_g, broker, mut c) = setup().await;
    let pri = fixture("messages/priority.json");
    let tag = receive_one(&broker, &mut c, "celery\x06\x166", &pri).await;
    make_stale(&mut c, &tag).await;

    assert_eq!(broker.restore_visible().await.unwrap(), 1);
    assert_eq!(c.llen::<_, usize>("celery").await.unwrap(), 0);
    let q = list(&mut c, "celery\x06\x166").await;
    assert_eq!(q, vec![with_redelivered(&pri)]);
}

async fn connections_received(c: &mut redis::aio::MultiplexedConnection) -> u64 {
    let info: String = redis::cmd("INFO")
        .arg("stats")
        .query_async(c)
        .await
        .unwrap();
    info.lines()
        .find_map(|l| l.strip_prefix("total_connections_received:"))
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

/// Warm shutdown gives back every ETA-held message over one connection.
#[tokio::test]
async fn restore_many_reuses_one_connection() {
    let (_g, broker, mut c) = setup().await;
    let mut tags = Vec::new();
    for i in 0..3 {
        let mut msg: Value = serde_json::from_str(&fixture("messages/add.json")).unwrap();
        msg["properties"]["delivery_tag"] = format!("tag-{i}").into();
        tags.push(receive_one(&broker, &mut c, "celery", &msg.to_string()).await);
    }
    // What opening one connection costs on this server's counter (a client
    // may count more than once, e.g. localhost resolving to ::1 and 127.0.0.1).
    let unknown = DeliveryTag("never-received".into());
    let c0 = connections_received(&mut c).await;
    broker.restore(&unknown).await.unwrap();
    let one = connections_received(&mut c).await - c0;
    assert!(one >= 1);

    tags.push(unknown);
    let before = connections_received(&mut c).await;
    let results = broker.restore_many(&tags, Duration::from_secs(5)).await;
    let after = connections_received(&mut c).await;
    assert_eq!(results.len(), 4);
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    assert_eq!(after - before, one, "one connection for all restores");
    assert_eq!(list(&mut c, "celery").await.len(), 3);
    assert_unacked_gone(&mut c).await;
}

#[tokio::test]
async fn restore_tag_now() {
    let (_g, broker, mut c) = setup().await;
    let add = fixture("messages/add.json");
    let tag = receive_one(&broker, &mut c, "celery", &add).await;
    // Something already waiting: restore appends with RPUSH, so it lands at the
    // BRPOP end and is consumed next.
    let _: () = c.lpush("celery", "\"other\"").await.unwrap();

    broker.restore(&tag).await.unwrap();
    let q = list(&mut c, "celery").await;
    assert_eq!(q.len(), 2);
    assert_eq!(q[1], with_redelivered(&add), "RPUSH puts it at the tail");
    assert_unacked_gone(&mut c).await;
}

#[tokio::test]
async fn restore_of_unknown_tag_is_a_noop() {
    let (_g, broker, mut c) = setup().await;
    let _: () = c
        .zadd("unacked_index", "ghost", now_secs() - 4000.0)
        .await
        .unwrap();
    broker.restore(&DeliveryTag("ghost".into())).await.unwrap();
    assert_eq!(c.llen::<_, usize>("celery").await.unwrap(), 0);
    assert_unacked_gone(&mut c).await;
    // A stale index entry without a record is cleaned up but not counted.
    let _: () = c
        .zadd("unacked_index", "ghost", now_secs() - 4000.0)
        .await
        .unwrap();
    assert_eq!(broker.restore_visible().await.unwrap(), 0);
    assert_unacked_gone(&mut c).await;
}

#[tokio::test]
async fn malformed_record_is_removed_not_looped() {
    let (_g, broker, mut c) = setup().await;
    let _: () = c.hset("unacked", "bad", "not json").await.unwrap();
    let _: () = c
        .zadd("unacked_index", "bad", now_secs() - 4000.0)
        .await
        .unwrap();
    assert_eq!(broker.restore_visible().await.unwrap(), 0);
    assert_unacked_gone(&mut c).await;
    assert_eq!(c.llen::<_, usize>("celery").await.unwrap(), 0);
}

#[tokio::test]
async fn priority_is_clamped_and_defaults_like_kombu() {
    let (_g, broker, mut c) = setup().await;
    let add = fixture("messages/add.json");
    // (properties.priority, expected list)
    let cases: Vec<(Value, &str)> = vec![
        (Value::Null, "celery"),
        (20.into(), "celery\x06\x169"),
        ((-4).into(), "celery"),
        ("7".into(), "celery\x06\x166"),
        (4.9.into(), "celery\x06\x163"),
        ("x".into(), "celery"),
    ];
    for (i, (pri, want)) in cases.into_iter().enumerate() {
        let mut v: Value = serde_json::from_str(&add).unwrap();
        v["properties"]["priority"] = pri.clone();
        let tag = format!("p-{i}");
        let rec = serde_json::json!([v, "", "celery"]).to_string();
        let _: () = c.hset("unacked", &tag, rec).await.unwrap();
        broker.restore(&DeliveryTag(tag)).await.unwrap();
        assert_eq!(
            c.llen::<_, usize>(want).await.unwrap(),
            1,
            "priority {pri} should go to {want:?}"
        );
        let _: () = c.del(want).await.unwrap();
    }
}

/// Writes to the watched `unacked` hash (an unrelated field) from another
/// connection until stopped, like other workers' receives/acks. `pause` of `None`
/// blasts pipelined writes back to back so nearly every `EXEC` aborts.
fn hammer_unacked(
    pause: Option<Duration>,
) -> (
    Arc<std::sync::atomic::AtomicBool>,
    tokio::task::JoinHandle<()>,
) {
    use std::sync::atomic::{AtomicBool, Ordering};
    let stop = Arc::new(AtomicBool::new(false));
    let s = stop.clone();
    let h = tokio::spawn(async move {
        let mut c = raw_conn().await;
        let mut n = 0u64;
        while !s.load(Ordering::Relaxed) {
            match pause {
                Some(p) => {
                    let _: () = c.hset("unacked", "hammer", n).await.unwrap();
                    tokio::time::sleep(p).await;
                }
                None => {
                    let mut pipe = redis::pipe();
                    for i in 0..200 {
                        pipe.hset("unacked", "hammer", n + i).ignore();
                    }
                    let _: () = pipe.query_async(&mut c).await.unwrap();
                }
            }
            n += 1;
        }
        let _: () = c.hdel("unacked", "hammer").await.unwrap();
    });
    (stop, h)
}

async fn stop_hammer(
    h: (
        Arc<std::sync::atomic::AtomicBool>,
        tokio::task::JoinHandle<()>,
    ),
) {
    h.0.store(true, std::sync::atomic::Ordering::Relaxed);
    h.1.await.unwrap();
}

/// Ten stale tags, each received under a distinct delivery tag.
async fn ten_stale(broker: &RedisBroker, c: &mut redis::aio::MultiplexedConnection) {
    let add = fixture("messages/add.json");
    for i in 0..10 {
        let mut v: Value = serde_json::from_str(&add).unwrap();
        v["properties"]["delivery_tag"] = format!("tag-{i}").into();
        let tag = receive_one(broker, c, "celery", &v.to_string()).await;
        make_stale(c, &tag).await;
    }
}

/// A contended tag is skipped, not fatal: the sweep returns `Ok` and nothing is lost
/// or duplicated.
#[tokio::test]
async fn contended_sweep_skips_tags_without_error() {
    let (_g, broker, mut c) = setup().await;
    ten_stale(&broker, &mut c).await;
    let h = hammer_unacked(None);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let r = broker.restore_visible().await;
    stop_hammer(h).await;
    let restored = r.expect("contention must not fail the sweep");
    let queued = c.llen::<_, usize>("celery").await.unwrap();
    let left = c.hlen::<_, usize>("unacked").await.unwrap();
    assert_eq!(queued, restored, "pushed exactly the counted messages");
    assert_eq!(
        queued + left,
        10,
        "every message is queued or still unacked"
    );
    assert!(
        !c.exists::<_, bool>("unacked_mutex").await.unwrap(),
        "mutex released"
    );
}

/// Under steady write load on `unacked`, repeated sweeps restore every stale tag
/// exactly once.
#[tokio::test]
async fn sweep_under_write_load_restores_everything() {
    let (_g, broker, mut c) = setup().await;
    ten_stale(&broker, &mut c).await;
    let h = hammer_unacked(Some(Duration::from_millis(1)));
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut total = 0;
    while c.zcard::<_, usize>("unacked_index").await.unwrap() > 0 {
        assert!(std::time::Instant::now() < deadline, "sweeps never drained");
        total += broker.restore_visible().await.expect("sweep must not fail");
    }
    stop_hammer(h).await;
    assert_eq!(total, 10);
    assert_eq!(c.llen::<_, usize>("celery").await.unwrap(), 10);
    assert_unacked_gone(&mut c).await;
}

/// `restore` (warm shutdown) retries without a cap like kombu's
/// `client.transaction`: it succeeds once the contention lets up instead of
/// leaving the message for the visibility timeout.
#[tokio::test]
async fn restore_retries_through_contention() {
    let (_g, broker, mut c) = setup().await;
    let broker = Arc::new(broker);
    let add = fixture("messages/add.json");
    let tag = receive_one(&broker, &mut c, "celery", &add).await;
    let h = hammer_unacked(None);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let b = broker.clone();
    let t = tag.clone();
    let restoring = tokio::spawn(async move { b.restore(&t).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop_hammer(h).await;
    tokio::time::timeout(Duration::from_secs(5), restoring)
        .await
        .expect("restore must finish once contention stops")
        .unwrap()
        .expect("contention must not fail restore");
    assert_eq!(list(&mut c, "celery").await, vec![with_redelivered(&add)]);
    assert_unacked_gone(&mut c).await;
}

#[tokio::test]
async fn concurrent_restores_push_once() {
    let (_g, b1, mut c) = setup().await;
    let b1 = Arc::new(b1);
    let b2 = Arc::new(broker().await);
    for round in 0..20 {
        let tag = receive_one(&b1, &mut c, "celery", &fixture("messages/add.json")).await;
        let mut handles = Vec::new();
        for i in 0..6 {
            let b = if i % 2 == 0 { b1.clone() } else { b2.clone() };
            let t = tag.clone();
            handles.push(tokio::spawn(async move { b.restore(&t).await }));
        }
        for h in handles {
            h.await.unwrap().unwrap();
        }
        assert_eq!(
            c.llen::<_, usize>("celery").await.unwrap(),
            1,
            "round {round}: restored more than once"
        );
        assert_unacked_gone(&mut c).await;
        let _: () = c.del("celery").await.unwrap();
    }
}

const KOMBU_RESTORE: &str = r#"
import sys
from kombu import Connection
with Connection(sys.argv[1]) as conn:
    ch = conn.default_channel
    before = ch.client.hlen('unacked')
    ch.qos.restore_visible()
    after = ch.client.hlen('unacked')
    assert before == 1 and after == 0, (before, after)
"#;

/// kombu's own `QoS.restore_visible` restores a record Burmese wrote, and gives the
/// same queue payload as Burmese's sweep on an identical record.
#[tokio::test]
async fn interop_with_celery_restore() {
    let Ok(py) = std::env::var("BURMESE_PY") else {
        eprintln!("skipping interop_with_celery_restore: BURMESE_PY is not set");
        return;
    };
    let (_g, broker, mut c) = setup().await;
    let add = fixture("messages/add.json");

    // kombu restores Burmese's record.
    let tag = receive_one(&broker, &mut c, "celery", &add).await;
    make_stale(&mut c, &tag).await;
    let out = tokio::process::Command::new(&py)
        .arg("-c")
        .arg(KOMBU_RESTORE)
        .arg(redis_url())
        .output()
        .await
        .expect("run BURMESE_PY");
    assert!(
        out.status.success(),
        "kombu helper failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let by_kombu = list(&mut c, "celery").await;
    assert_eq!(by_kombu, vec![with_redelivered(&add)]);
    assert_unacked_gone(&mut c).await;

    // Burmese restores an identical record: same result.
    let _: () = c.del("celery").await.unwrap();
    let tag = receive_one(&broker, &mut c, "celery", &add).await;
    make_stale(&mut c, &tag).await;
    assert_eq!(broker.restore_visible().await.unwrap(), 1);
    let by_burmese = list(&mut c, "celery").await;
    assert_eq!(by_burmese, by_kombu);
    assert_unacked_gone(&mut c).await;
}
