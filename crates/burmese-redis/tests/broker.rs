//! Integration tests for the kombu-compatible Redis broker.
//!
//! Needs a Redis at `BURMESE_TEST_REDIS_URL` (default `redis://localhost:6379/15`; `make up`).
//! Every test FLUSHDBs, so tests are serialized with a global mutex.
use burmese_core::traits::{Broker, DeliveryTag};
use burmese_redis::{RedisBroker, RedisConfig, brpop_keys};
use redis::AsyncCommands;
use serde_json::Value;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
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

/// Lock, FLUSHDB, and connect a broker.
async fn setup() -> (
    MutexGuard<'static, ()>,
    RedisBroker,
    redis::aio::MultiplexedConnection,
) {
    let guard = SERIAL.lock().await;
    let mut c = raw_conn().await;
    let _: () = redis::cmd("FLUSHDB").query_async(&mut c).await.unwrap();
    let cfg = RedisConfig {
        url: redis_url(),
        ..RedisConfig::default()
    };
    let broker = RedisBroker::connect(cfg).await.unwrap();
    (guard, broker, c)
}

/// `CLIENT KILL TYPE normal` from a fresh connection; returns the number killed.
async fn kill_normal_clients() -> usize {
    let mut killer = raw_conn().await;
    redis::cmd("CLIENT")
        .arg("KILL")
        .arg("TYPE")
        .arg("normal")
        .query_async(&mut killer)
        .await
        .unwrap()
}

fn qs(names: &[&str]) -> Vec<String> {
    names.iter().map(|s| s.to_string()).collect()
}

fn tag_of(payload: &str) -> String {
    let v: Value = serde_json::from_str(payload).unwrap();
    v["properties"]["delivery_tag"]
        .as_str()
        .unwrap()
        .to_string()
}

fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
}

#[test]
fn default_config_matches_kombu() {
    let c = RedisConfig::default();
    assert_eq!(c.visibility_timeout, Duration::from_secs(3600));
    assert_eq!(c.priority_steps, vec![0, 3, 6, 9]);
    assert_eq!(c.sep, "\x06\x16");
    assert_eq!(c.result_expires, Some(Duration::from_secs(86400)));
    assert_eq!(c.record_expires, Duration::from_secs(86400));
}

#[test]
fn brpop_key_order_matches_kombu() {
    let keys = brpop_keys(&qs(&["a", "b"]), &RedisConfig::default());
    assert_eq!(
        keys,
        qs(&[
            "a",
            "b",
            "a\x06\x163",
            "b\x06\x163",
            "a\x06\x166",
            "b\x06\x166",
            "a\x06\x169",
            "b\x06\x169",
        ])
    );
}

#[tokio::test]
async fn receive_records_unacked_like_kombu() {
    let (_g, broker, mut c) = setup().await;
    let add = fixture("messages/add.json");
    let tag = tag_of(&add);
    let _: () = c.lpush("celery", &add).await.unwrap();

    let d = broker
        .receive(&qs(&["celery"]), Duration::from_secs(1))
        .await
        .unwrap()
        .expect("a delivery");
    assert_eq!(d.tag.0, tag);
    assert_eq!(d.queue, "celery");
    assert_eq!(d.message.id, "00000000-0000-4000-8000-000000000001");

    let rec: String = c.hget("unacked", &tag).await.unwrap();
    let rec: Value = serde_json::from_str(&rec).unwrap();
    let pushed: Value = serde_json::from_str(&add).unwrap();
    assert_eq!(rec, Value::Array(vec![pushed, "".into(), "celery".into()]));

    let score: f64 = c.zscore("unacked_index", &tag).await.unwrap();
    assert!(
        (score - now_secs()).abs() < 2.0,
        "score {score} not within 2s of now"
    );
}

#[tokio::test]
async fn ack_clears_unacked() {
    let (_g, broker, mut c) = setup().await;
    let add = fixture("messages/add.json");
    let _: () = c.lpush("celery", &add).await.unwrap();
    let d = broker
        .receive(&qs(&["celery"]), Duration::from_secs(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(c.hlen::<_, usize>("unacked").await.unwrap(), 1);
    broker.ack(&d.tag).await.unwrap();
    assert_eq!(c.hlen::<_, usize>("unacked").await.unwrap(), 0);
    assert_eq!(c.zcard::<_, usize>("unacked_index").await.unwrap(), 0);
}

#[tokio::test]
async fn unacked_value_matches_fixture() {
    let (_g, broker, mut c) = setup().await;
    let add = fixture("messages/add.json");
    let tag = tag_of(&add);
    let _: () = c.lpush("celery", &add).await.unwrap();
    broker
        .receive(&qs(&["celery"]), Duration::from_secs(1))
        .await
        .unwrap()
        .unwrap();

    let ours: Value =
        serde_json::from_str(&c.hget::<_, _, String>("unacked", &tag).await.unwrap()).unwrap();
    let theirs: Value = serde_json::from_str(&fixture("unacked.json")).unwrap();
    let (ours, theirs) = (ours.as_array().unwrap(), theirs.as_array().unwrap());
    assert_eq!(ours.len(), theirs.len());
    assert_eq!(ours.len(), 3);
    assert!(
        theirs[0].is_object() && ours[0].is_object(),
        "payload must be nested object"
    );
    assert_eq!(ours[1], theirs[1]);
    assert_eq!(ours[2], theirs[2]);
    let keys = |v: &Value| {
        let mut k: Vec<String> = v.as_object().unwrap().keys().cloned().collect();
        k.sort();
        k
    };
    assert_eq!(keys(&ours[0]), keys(&theirs[0]));
}

#[tokio::test]
async fn priority_zero_wins() {
    let (_g, broker, mut c) = setup().await;
    let _: () = c
        .lpush("celery\x06\x166", fixture("messages/priority.json"))
        .await
        .unwrap();
    let _: () = c
        .lpush("celery", fixture("messages/add.json"))
        .await
        .unwrap();

    let first = broker
        .receive(&qs(&["celery"]), Duration::from_secs(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.message.id, "00000000-0000-4000-8000-000000000001");
    let second = broker
        .receive(&qs(&["celery"]), Duration::from_secs(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.message.id, "00000000-0000-4000-8000-000000000005");
    assert_eq!(second.queue, "celery", "priority suffix must be stripped");
}

#[tokio::test]
async fn receive_times_out_with_none() {
    let (_g, broker, _c) = setup().await;
    let t = Instant::now();
    let r = broker
        .receive(&qs(&["celery"]), Duration::from_secs(1))
        .await
        .unwrap();
    assert!(r.is_none());
    assert!(t.elapsed() >= Duration::from_millis(900));
}

#[tokio::test]
async fn poison_message_is_dropped_not_looped() {
    let (_g, broker, mut c) = setup().await;
    let _: () = c.lpush("celery", "not json").await.unwrap();
    let r = broker
        .receive(&qs(&["celery"]), Duration::from_secs(1))
        .await
        .unwrap();
    assert!(r.is_none());
    assert_eq!(c.hlen::<_, usize>("unacked").await.unwrap(), 0);
    assert_eq!(c.zcard::<_, usize>("unacked_index").await.unwrap(), 0);
    assert_eq!(c.llen::<_, usize>("celery").await.unwrap(), 0);
}

#[tokio::test]
async fn unparseable_envelope_with_tag_is_acked() {
    let (_g, broker, mut c) = setup().await;
    // Valid JSON with a delivery tag, but protocol v1 (no `task` header): recorded, then acked.
    let bad = r#"{"body": "e30=", "content-type": "application/json", "content-encoding": "utf-8", "headers": {"id": "bad-1"}, "properties": {"delivery_tag": "t-bad", "body_encoding": "base64", "delivery_info": {"exchange": "", "routing_key": "celery"}}}"#;
    let _: () = c.lpush("celery", bad).await.unwrap();
    let r = broker
        .receive(&qs(&["celery"]), Duration::from_secs(1))
        .await
        .unwrap();
    assert!(r.is_none());
    assert_eq!(c.hlen::<_, usize>("unacked").await.unwrap(), 0);
    assert_eq!(c.zcard::<_, usize>("unacked_index").await.unwrap(), 0);
    assert_eq!(c.llen::<_, usize>("celery").await.unwrap(), 0);
}

#[tokio::test]
async fn round_robin_across_queues() {
    let (_g, broker, mut c) = setup().await;
    let add = fixture("messages/add.json");
    for q in ["a", "a", "b"] {
        let _: () = c.lpush(q, &add).await.unwrap();
    }
    let queues = qs(&["a", "b"]);
    let mut got = Vec::new();
    for _ in 0..3 {
        let d = broker
            .receive(&queues, Duration::from_secs(1))
            .await
            .unwrap()
            .unwrap();
        got.push(d.queue);
    }
    // After consuming from `a`, kombu moves `a` to the end of the cycle, so `b` goes next.
    assert_eq!(got, qs(&["a", "b", "a"]));
}

#[tokio::test]
async fn reconnects_after_client_kill() {
    let (_g, broker, mut c) = setup().await;
    let add = fixture("messages/add.json");
    let queues = qs(&["celery"]);
    let _: () = c.lpush("celery", &add).await.unwrap();
    let d = broker
        .receive(&queues, Duration::from_secs(1))
        .await
        .unwrap()
        .unwrap();
    broker.ack(&d.tag).await.unwrap();

    let killed = kill_normal_clients().await;
    assert!(killed >= 2, "CLIENT KILL hit only {killed} clients");
    drop(c);

    // The kill also dropped `c`; push from a fresh connection.
    let mut c2 = raw_conn().await;
    let _: () = c2.lpush("celery", &add).await.unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match broker.receive(&queues, Duration::from_secs(1)).await {
            Ok(Some(d)) => {
                assert_eq!(d.message.id, "00000000-0000-4000-8000-000000000001");
                broker.ack(&d.tag).await.unwrap();
                break;
            }
            Ok(None) | Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await
            }
            other => panic!("no message after reconnect: {other:?}"),
        }
    }
    assert_eq!(c2.hlen::<_, usize>("unacked").await.unwrap(), 0);
}

#[tokio::test]
async fn reconnects_when_killed_during_inflight_brpop() {
    let (_g, broker, c) = setup().await;
    let broker = Arc::new(broker);
    let add = fixture("messages/add.json");
    let queues = qs(&["celery"]);

    let b = broker.clone();
    let q = queues.clone();
    let inflight = tokio::spawn(async move { b.receive(&q, Duration::from_secs(5)).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!inflight.is_finished(), "BRPOP should still be blocked");

    let killed = kill_normal_clients().await;
    assert!(killed >= 2, "CLIENT KILL hit only {killed} clients");
    drop(c);
    let mut c2 = raw_conn().await;
    let _: () = c2.lpush("celery", &add).await.unwrap();

    // The in-flight receive sees the drop and its single BRPOP retry gets the message.
    let d = tokio::time::timeout(Duration::from_secs(10), inflight)
        .await
        .expect("receive must not hang")
        .unwrap()
        .expect("drop during BRPOP is retried internally")
        .expect("message delivered");
    assert_eq!(d.message.id, "00000000-0000-4000-8000-000000000001");
    broker.ack(&d.tag).await.unwrap();
    assert_eq!(c2.hlen::<_, usize>("unacked").await.unwrap(), 0);
}

#[tokio::test]
async fn stalled_brpop_hits_deadline_then_recovers() {
    let guard = SERIAL.lock().await;
    let mut c = raw_conn().await;
    let _: () = redis::cmd("FLUSHDB").query_async(&mut c).await.unwrap();
    let cfg = RedisConfig {
        url: redis_url(),
        ..RedisConfig::default()
    };
    let broker = RedisBroker::connect(cfg)
        .await
        .unwrap()
        .with_brpop_deadline_margin(Duration::from_millis(300));
    let queues = qs(&["celery"]);

    // Stall the server like a silently dead link: the BRPOP gets no reply.
    let _: () = redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(2000)
        .arg("ALL")
        .query_async(&mut c)
        .await
        .unwrap();
    let t = Instant::now();
    let r = broker.receive(&queues, Duration::from_millis(200)).await;
    let waited = t.elapsed();
    assert!(r.is_err(), "deadline must surface as Err, got {r:?}");
    assert!(
        waited < Duration::from_millis(1500),
        "receive waited {waited:?}; deadline did not fire"
    );

    // After the stall, the rebuilt connection consumes again.
    tokio::time::sleep(Duration::from_millis(2100).saturating_sub(t.elapsed())).await;
    let _: () = c
        .lpush("celery", fixture("messages/add.json"))
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match broker.receive(&queues, Duration::from_secs(1)).await {
            Ok(Some(d)) => {
                assert_eq!(d.message.id, "00000000-0000-4000-8000-000000000001");
                break;
            }
            Ok(None) | Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await
            }
            other => panic!("no message after deadline rebuild: {other:?}"),
        }
    }
    drop(guard);
}

#[tokio::test]
async fn empty_delivery_tag_is_dropped_not_recorded() {
    let (_g, broker, mut c) = setup().await;
    let mut v: Value = serde_json::from_str(&fixture("messages/add.json")).unwrap();
    v["properties"]["delivery_tag"] = "".into();
    let _: () = c.lpush("celery", v.to_string()).await.unwrap();
    let r = broker
        .receive(&qs(&["celery"]), Duration::from_secs(1))
        .await
        .unwrap();
    assert!(r.is_none());
    assert_eq!(c.hlen::<_, usize>("unacked").await.unwrap(), 0);
    assert_eq!(c.llen::<_, usize>("celery").await.unwrap(), 0);
}

#[tokio::test]
async fn queue_reader_pages_across_priority_lists_without_consuming() {
    use burmese_core::traits::QueueReader;
    use burmese_redis::RedisQueueReader;
    let (_g, _broker, mut c) = setup().await;
    let cfg = RedisConfig {
        url: redis_url(),
        ..RedisConfig::default()
    };
    let msg = |id: &str| {
        fixture("messages/add.json").replacen(r#""id": "00000000"#, &format!(r#""id": "{id}"#), 1)
    };
    // Producers LPUSH: the newest is at index 0.
    for (key, id) in [
        ("q", "p0old"),
        ("q", "p0new"),
        ("q\x06\x163", "p3"),
        ("q\x06\x169", "p9"),
    ] {
        let _: () = c.lpush(key, msg(id)).await.unwrap();
    }
    let _: () = c.lpush("q\x06\x163", "garbage").await.unwrap();
    let reader = RedisQueueReader::connect(cfg).await.unwrap();
    let qs = ["q".to_string()];
    let ids = |page: &[burmese_core::traits::QueuedMessage]| -> Vec<String> {
        page.iter()
            .map(|m| m.message.id.split('-').next().unwrap().to_string())
            .collect()
    };
    let (total, page) = reader.peek(&qs, 0, 10).await.unwrap();
    assert_eq!(total, 5);
    assert_eq!(ids(&page), ["p0new", "p0old", "p3", "p9"]);
    assert!(page.iter().all(|m| m.queue == "q"));
    // A page that starts inside one list and ends inside another.
    let (_, page) = reader.peek(&qs, 1, 2).await.unwrap();
    assert_eq!(ids(&page), ["p0old"]); // the garbage entry is left out
    let (_, page) = reader.peek(&qs, 4, 10).await.unwrap();
    assert_eq!(ids(&page), ["p9"]);
    let left: usize = c.llen("q").await.unwrap();
    assert_eq!(left, 2);
}

#[tokio::test]
async fn publisher_pushes_like_a_producer_and_lengths_count_every_priority() {
    use burmese_core::traits::{Broker, Publisher, QueueReader};
    use burmese_redis::{RedisPublisher, RedisQueueReader};
    let (_g, broker, mut c) = setup().await;
    let cfg = RedisConfig {
        url: redis_url(),
        ..RedisConfig::default()
    };
    let publisher = RedisPublisher::connect(cfg.clone()).await.unwrap();
    let mut msg: serde_json::Value = serde_json::from_str(&fixture("messages/add.json")).unwrap();
    publisher.publish("q", &msg).await.unwrap();
    msg["properties"]["priority"] = 7.into();
    publisher.publish("q", &msg).await.unwrap();
    let _: () = c.lpush("other", "x").await.unwrap();
    assert_eq!(c.llen::<_, usize>("q\x06\x166").await.unwrap(), 1);

    let reader = RedisQueueReader::connect(cfg).await.unwrap();
    let lens = reader.lengths(&qs(&["q", "other", "empty"])).await.unwrap();
    assert_eq!(lens, [2, 1, 0]);

    let d = broker
        .receive(&qs(&["q"]), Duration::from_secs(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d.message.task, "sampleapp.tasks.add");
}

/// The `add` fixture with its own task id and delivery tag.
fn add_message(id: &str) -> String {
    let mut v: Value = serde_json::from_str(&fixture("messages/add.json")).unwrap();
    v["headers"]["id"] = Value::from(id);
    v["properties"]["delivery_tag"] = Value::from(format!("tag-{id}"));
    v.to_string()
}

#[tokio::test]
async fn requeue_goes_to_the_back_and_is_redelivered() {
    let (_g, broker, mut c) = setup().await;
    let q = qs(&["celery"]);
    let _: () = c.lpush("celery", add_message("a")).await.unwrap();
    let _: () = c.lpush("celery", add_message("b")).await.unwrap();
    let a = broker
        .receive(&q, Duration::from_secs(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(a.message.id, "a");
    broker.requeue(&a.tag).await.unwrap();
    assert_eq!(c.hlen::<_, usize>("unacked").await.unwrap(), 0);
    let next = broker
        .receive(&q, Duration::from_secs(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.message.id, "b", "requeued message must go to the back");
    let again = broker
        .receive(&q, Duration::from_secs(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(again.message.id, "a");
    assert!(again.message.delivery_info.redelivered);
}

#[tokio::test]
async fn requeue_of_unknown_tag_is_noop() {
    let (_g, broker, mut c) = setup().await;
    broker.requeue(&DeliveryTag("nope".into())).await.unwrap();
    assert_eq!(c.llen::<_, usize>("celery").await.unwrap(), 0);
}

/// Kills the connections in this test DB whose last command was `cmd`.
async fn kill_clients_by_last_cmd(c: &mut redis::aio::MultiplexedConnection, cmd: &str) -> usize {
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

/// Celery retries a publish on a connection error (`task_publish_retry`): the
/// first publish after Redis closed an idle connection must not fail.
#[tokio::test]
async fn publish_survives_a_dropped_connection() {
    use burmese_core::traits::Publisher;
    use burmese_redis::RedisPublisher;
    let (_g, _broker, mut c) = setup().await;
    let cfg = RedisConfig {
        url: redis_url(),
        ..RedisConfig::default()
    };
    let publisher = RedisPublisher::connect(cfg).await.unwrap();
    let msg: serde_json::Value = serde_json::from_str(&fixture("messages/add.json")).unwrap();
    publisher.publish("q", &msg).await.unwrap();
    assert_eq!(kill_clients_by_last_cmd(&mut c, "lpush").await, 1);
    publisher.publish("q", &msg).await.unwrap();
    assert_eq!(c.llen::<_, usize>("q").await.unwrap(), 2);
}
