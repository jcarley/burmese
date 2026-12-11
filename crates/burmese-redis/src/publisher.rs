//! Publishing messages onto the kombu queue lists, as a Celery producer does.
use crate::keys::queue_for_priority;
use crate::restore::message_priority;
use crate::{RedisConfig, client};
use async_trait::async_trait;
use burmese_core::traits::{BrokerError, Publisher};
use redis::aio::ConnectionManager;
use serde_json::Value;

pub struct RedisPublisher {
    cfg: RedisConfig,
    conn: ConnectionManager,
}

fn redis_err(e: redis::RedisError) -> BrokerError {
    BrokerError::Message(format!("redis: {e}"))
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
        redis::cmd("LPUSH")
            .arg(key)
            .arg(payload.to_string())
            .query_async::<()>(&mut self.conn.clone())
            .await
            .map_err(redis_err)
    }
}
