//! Publishing messages onto the kombu queue lists, as a Celery producer does.
use crate::keys::queue_for_priority;
use crate::restore::message_priority;
use crate::{RedisConfig, client};
use async_trait::async_trait;
use burmese_core::traits::{BrokerError, Publisher};
use redis::aio::ConnectionManager;
use serde_json::Value;
use std::time::Duration;

pub struct RedisPublisher {
    cfg: RedisConfig,
    conn: ConnectionManager,
}

fn redis_err(e: redis::RedisError) -> BrokerError {
    BrokerError::Message(format!("redis: {e}"))
}

const PUBLISH_RETRY_WAITS: [Duration; 3] = [
    Duration::ZERO,
    Duration::from_millis(200),
    Duration::from_millis(200),
];

/// A connection error worth retrying, as Celery's policy does. A timeout is
/// left out, unlike Celery: the LPUSH likely landed and a retry would run the
/// task twice. A connection dropped mid-reply can still do that, as in Celery.
fn retryable(e: &redis::RedisError) -> bool {
    !e.is_timeout() && (e.is_connection_dropped() || e.is_connection_refusal() || e.is_io_error())
}

impl RedisPublisher {
    pub async fn connect(cfg: RedisConfig) -> Result<Self, BrokerError> {
        let (_, conn) = client::connect_manager(&cfg).await.map_err(redis_err)?;
        Ok(Self { cfg, conn })
    }
}

#[async_trait]
impl Publisher for RedisPublisher {
    async fn publish(&self, queue: &str, payload: &Value) -> Result<(), BrokerError> {
        // kombu `_put`: LPUSH onto the priority's list (consumers BRPOP the tail).
        let key = queue_for_priority(queue, message_priority(payload), &self.cfg);
        let body = payload.to_string();
        // Celery's default task_publish_retry_policy: 3 retries, 0 s then 0.2 s
        // apart. A dropped connection is reconnected by the manager meanwhile.
        let mut waits = PUBLISH_RETRY_WAITS.iter();
        loop {
            let sent = redis::cmd("LPUSH")
                .arg(&key)
                .arg(&body)
                .query_async::<()>(&mut self.conn.clone())
                .await;
            match (sent, waits.next()) {
                (Err(e), Some(wait)) if retryable(&e) => tokio::time::sleep(*wait).await,
                (sent, _) => return sent.map_err(redis_err),
            }
        }
    }
}
