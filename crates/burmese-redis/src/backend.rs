//! Celery-compatible result backend: `celery-task-meta-<id>` plus its pub/sub channel.
//!
//! Celery clients wait on a result by `SUBSCRIBE`-ing to the key, so every write is
//! also a `PUBLISH` of the same JSON (as Celery's own Redis backend does).
use crate::RedisConfig;
use async_trait::async_trait;
use burmese_core::result::ResultMeta;
use burmese_core::state::TaskState;
use burmese_core::traits::{BackendError, ResultBackend, StoreOutcome};
use redis::AsyncCommands;
use redis::aio::ConnectionManager;
use serde_json::Value;

pub struct RedisResultBackend {
    cfg: RedisConfig,
    conn: ConnectionManager,
}

fn redis_err(e: redis::RedisError) -> BackendError {
    BackendError::Message(format!("redis: {e}"))
}

fn meta_key(task_id: &str) -> String {
    format!("celery-task-meta-{task_id}")
}

impl RedisResultBackend {
    pub async fn connect(cfg: RedisConfig) -> Result<Self, BackendError> {
        let client = redis::Client::open(cfg.url.as_str()).map_err(redis_err)?;
        let conn = ConnectionManager::new(client).await.map_err(redis_err)?;
        Ok(Self { cfg, conn })
    }
}

#[async_trait]
impl ResultBackend for RedisResultBackend {
    async fn store(&self, meta: &ResultMeta) -> Result<StoreOutcome, BackendError> {
        let key = meta_key(&meta.task_id);
        let mut conn = self.conn.clone();

        let existing: Option<String> = conn.get(&key).await.map_err(redis_err)?;
        if let Some(raw) = existing
            && let Ok(v) = serde_json::from_str::<Value>(&raw)
            && v["status"].as_str().and_then(TaskState::parse) == Some(TaskState::Success)
        {
            return Ok(StoreOutcome::SkippedAlreadySucceeded);
        }

        let json = serde_json::to_string(&meta.to_json())
            .map_err(|e| BackendError::Message(e.to_string()))?;
        let mut pipe = redis::pipe();
        pipe.atomic();
        match self.cfg.result_expires {
            Some(ttl) => pipe
                .cmd("SETEX")
                .arg(&key)
                .arg(ttl.as_secs().max(1))
                .arg(&json),
            None => pipe.cmd("SET").arg(&key).arg(&json),
        }
        .ignore()
        .cmd("PUBLISH")
        .arg(&key)
        .arg(&json)
        .ignore();
        let _: () = pipe.query_async(&mut conn).await.map_err(redis_err)?;
        Ok(StoreOutcome::Stored)
    }

    async fn get(&self, task_id: &str) -> Result<Option<ResultMeta>, BackendError> {
        let mut conn = self.conn.clone();
        let raw: Option<String> = conn.get(meta_key(task_id)).await.map_err(redis_err)?;
        let Some(raw) = raw else { return Ok(None) };
        let v: Value =
            serde_json::from_str(&raw).map_err(|e| BackendError::Message(e.to_string()))?;
        ResultMeta::from_json(&v)
            .map(Some)
            .map_err(|e| BackendError::Message(e.to_string()))
    }
}
