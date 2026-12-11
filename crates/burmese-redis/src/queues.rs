//! Read-only view of the kombu queue lists, for the dashboard.
use crate::keys::{brpop_keys, queue_of_key};
use crate::{RedisConfig, client};
use async_trait::async_trait;
use burmese_core::protocol::parse_envelope;
use burmese_core::traits::{BrokerError, QueueReader, QueuedMessage};
use redis::aio::ConnectionManager;

/// Looks at the queues with `LLEN`/`LRANGE` only: it never takes a message.
pub struct RedisQueueReader {
    cfg: RedisConfig,
    conn: ConnectionManager,
}

fn redis_err(e: redis::RedisError) -> BrokerError {
    BrokerError::Message(format!("redis: {e}"))
}

impl RedisQueueReader {
    pub async fn connect(cfg: RedisConfig) -> Result<Self, BrokerError> {
        let (_, conn) = client::connect_manager(&cfg).await.map_err(redis_err)?;
        Ok(Self { cfg, conn })
    }

    /// `LLEN` of each of `keys`.
    async fn lens(&self, keys: &[String]) -> Result<Vec<usize>, BrokerError> {
        let mut pipe = redis::pipe();
        for k in keys {
            pipe.cmd("LLEN").arg(k);
        }
        pipe.query_async(&mut self.conn.clone())
            .await
            .map_err(redis_err)
    }
}

#[async_trait]
impl QueueReader for RedisQueueReader {
    async fn peek(
        &self,
        queues: &[String],
        offset: usize,
        limit: usize,
    ) -> Result<(usize, Vec<QueuedMessage>), BrokerError> {
        // Priority-major, as BRPOP takes them; producers LPUSH, so index 0 is
        // the newest of each list.
        let keys = brpop_keys(queues, &self.cfg);
        let mut conn = self.conn.clone();
        let lens = self.lens(&keys).await?;
        let total = lens.iter().sum();

        let (mut skip, mut want) = (offset, limit);
        let mut pipe = redis::pipe();
        let mut ranged = Vec::new();
        for (k, &len) in keys.iter().zip(&lens) {
            if want == 0 {
                break;
            }
            if skip >= len {
                skip -= len;
                continue;
            }
            let take = want.min(len - skip);
            pipe.cmd("LRANGE").arg(k).arg(skip).arg(skip + take - 1);
            ranged.push(k);
            (skip, want) = (0, want - take);
        }
        if ranged.is_empty() {
            return Ok((total, vec![]));
        }
        let pages: Vec<Vec<Vec<u8>>> = pipe.query_async(&mut conn).await.map_err(redis_err)?;
        let page = ranged
            .iter()
            .zip(pages)
            .flat_map(|(k, raws)| {
                let queue = queue_of_key(k, &self.cfg).to_string();
                raws.into_iter().filter_map(move |raw| {
                    let (_, message) = parse_envelope(&raw).ok()?;
                    Some(QueuedMessage {
                        queue: queue.clone(),
                        message,
                    })
                })
            })
            .collect();
        Ok((total, page))
    }

    async fn lengths(&self, queues: &[String]) -> Result<Vec<usize>, BrokerError> {
        // brpop_keys is priority-major: key i belongs to queue i % queues.len().
        let lens = self.lens(&brpop_keys(queues, &self.cfg)).await?;
        let mut out = vec![0; queues.len()];
        for (i, n) in lens.into_iter().enumerate() {
            out[i % queues.len()] += n;
        }
        Ok(out)
    }
}
