//! Celery-compatible result backend: `celery-task-meta-<id>` plus its pub/sub channel.
//!
//! Celery clients wait on a result by `SUBSCRIBE`-ing to the key, so every write is
//! also a `PUBLISH` of the same JSON (as Celery's own Redis backend does).
use crate::{DEFAULT_SOCKET_TIMEOUT, RedisConfig};
use async_trait::async_trait;
use burmese_core::result::ResultMeta;
use burmese_core::state::TaskState;
use burmese_core::traits::{BackendError, ResultBackend, StoreOutcome};
use futures_util::StreamExt;
use redis::AsyncCommands;
use redis::aio::ConnectionManager;
use serde_json::Value;
use std::time::Duration;
use tokio::time::Instant;

pub struct RedisResultBackend {
    cfg: RedisConfig,
    client: redis::Client,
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
        let (client, conn) = crate::client::connect_manager(&cfg)
            .await
            .map_err(redis_err)?;
        Ok(Self { cfg, client, conn })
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

    async fn wait(
        &self,
        task_id: &str,
        timeout: Option<Duration>,
    ) -> Result<Option<ResultMeta>, BackendError> {
        let deadline = timeout.map(|t| Instant::now() + t);
        // Subscribe first, then GET: a result stored in between is found by the
        // GET, one stored after it is PUBLISHed to us (Celery's ResultConsumer).
        let mut pubsub = bounded(
            self.cfg.socket_connect_timeout,
            self.client.get_async_pubsub(),
        )
        .await?;
        bounded(self.cfg.socket_timeout, pubsub.subscribe(meta_key(task_id))).await?;
        let mut messages = pubsub.on_message();
        // A PUBLISH lost to a reconnect is caught by the next GET.
        let recheck = self.cfg.socket_timeout.unwrap_or(DEFAULT_SOCKET_TIMEOUT);
        loop {
            if let Some(meta) = self.get(task_id).await?
                && meta.status.is_ready()
            {
                return Ok(Some(meta));
            }
            let slice = match deadline {
                Some(d) => {
                    let left = d.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        return Ok(None);
                    }
                    left.min(recheck)
                }
                None => recheck,
            };
            match tokio::time::timeout(slice, messages.next()).await {
                Ok(Some(_)) | Err(_) => {} // a new state, or time to recheck: GET again
                Ok(None) => {
                    return Err(BackendError::Message(
                        "redis: result subscription closed".into(),
                    ));
                }
            }
        }
    }
}

/// `f`, failing with a timeout error after `limit` (`None`: no limit).
async fn bounded<T>(
    limit: Option<Duration>,
    f: impl Future<Output = redis::RedisResult<T>>,
) -> Result<T, BackendError> {
    match limit {
        Some(l) => tokio::time::timeout(l, f)
            .await
            .map_err(|_| BackendError::Message("redis: timed out".into()))?
            .map_err(redis_err),
        None => f.await.map_err(redis_err),
    }
}
