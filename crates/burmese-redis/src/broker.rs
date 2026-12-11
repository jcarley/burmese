//! kombu-compatible consume and ack over Redis lists.
//!
//! Mirrors kombu 5.7's Redis transport so Burmese and Celery workers can share
//! queues: `BRPOP` in `_brpop_start` key order, the `unacked` / `unacked_index`
//! ack-emulation records of `QoS.append`, and `_remove_from_indices` for ack.
use crate::RedisConfig;
use crate::client;
use crate::keys::{UNACKED, UNACKED_INDEX, brpop_keys, queue_of_key};
use crate::restore::{self, RestoreError, now_secs};
use async_trait::async_trait;
use burmese_core::protocol::parse_envelope;
use burmese_core::traits::{Broker, BrokerError, Delivery, DeliveryTag};
use redis::aio::{ConnectionManager, MultiplexedConnection};
use redis::{RedisError, Value as RValue};
use serde_json::Value;
use std::time::Duration;
use tracing::{error, warn};

/// Attempts at writing the unacked record after a pop. The message is already off
/// the list, so a transient drop (the manager reconnects) must not lose it.
const RECORD_ATTEMPTS: usize = 3;
/// `BRPOP 0` blocks forever, so never send less than this.
const MIN_BRPOP_TIMEOUT: Duration = Duration::from_millis(10);
/// Client deadline for a `BRPOP` beyond its server timeout. A reply this late means
/// the link is silently dead (NAT/LB idle drop, failover, partition): the blocking
/// connection is rebuilt instead of waiting for OS TCP keepalive.
const BRPOP_DEADLINE_MARGIN: Duration = Duration::from_secs(10);

pub struct RedisBroker {
    cfg: RedisConfig,
    /// Non-blocking commands (record, ack).
    conn: ConnectionManager,
    /// Dedicated to `BRPOP` so a blocked pop never stalls other commands. It has no
    /// client response timeout: giving up before the server does would let the
    /// server pop a message nobody reads.
    blocking: tokio::sync::Mutex<ConnectionManager>,
    /// Used to rebuild `blocking` after a missed deadline.
    client: redis::Client,
    /// See [`BRPOP_DEADLINE_MARGIN`].
    brpop_margin: Duration,
    /// kombu `_queue_cycle`: round-robin order of the consumed queues.
    cycle: std::sync::Mutex<Vec<String>>,
}

/// Result of [`RedisBroker::pop_and_record`].
enum Popped {
    /// Popped and recorded in `unacked` under `tag`.
    Recorded {
        queue: String,
        tag: String,
        payload: Value,
        raw: Vec<u8>,
    },
    /// Popped but not JSON or without a delivery tag: logged and dropped, never
    /// recorded (a record would be restored by the sweep and loop forever).
    Dropped { queue: String },
}

enum BrpopError {
    Redis(RedisError),
    /// No reply within timeout + margin; the blocking connection was replaced.
    Deadline(Duration),
}

fn redis_err(e: RedisError) -> BrokerError {
    BrokerError::Message(format!("redis: {e}"))
}

fn restore_err(e: RestoreError) -> BrokerError {
    BrokerError::Message(e.to_string())
}

fn brpop_err(e: BrpopError) -> BrokerError {
    match e {
        BrpopError::Redis(e) => redis_err(e),
        BrpopError::Deadline(d) => {
            warn!(
                ?d,
                "BRPOP got no reply before its deadline; blocking connection rebuilt"
            );
            BrokerError::Message(format!(
                "redis: BRPOP got no reply within {d:?}; connection rebuilt"
            ))
        }
    }
}

fn task_id(payload: &Value) -> &str {
    payload["headers"]["id"].as_str().unwrap_or("<unknown>")
}

/// kombu `QoS.append` value: `json.dumps([message._raw, exchange, routing_key])`.
/// The payload's own bytes are embedded as the first element, so it is a nested
/// object (not a JSON string) and stays byte-for-byte what was pushed.
fn unacked_value(raw: &[u8], payload: &Value, queue: &str) -> String {
    let info = &payload["properties"]["delivery_info"];
    let ex = info["exchange"].as_str().unwrap_or("");
    let rk = info["routing_key"].as_str().unwrap_or(queue);
    let body = match std::str::from_utf8(raw) {
        Ok(s) => s.trim().to_string(),
        Err(_) => payload.to_string(),
    };
    format!("[{body}, {}, {}]", Value::from(ex), Value::from(rk))
}

/// Make the round-robin cycle hold exactly `queues`, keeping its order if it does.
fn reconcile(cycle: &mut Vec<String>, queues: &[String]) {
    let same = cycle.len() == queues.len() && queues.iter().all(|q| cycle.contains(q));
    if !same {
        *cycle = queues.to_vec();
    }
}

/// kombu `round_robin_cycle.rotate`: move the queue just consumed to the end.
fn rotate(cycle: &mut Vec<String>, last_used: &str) {
    if let Some(i) = cycle.iter().position(|q| q == last_used) {
        let q = cycle.remove(i);
        cycle.push(q);
    }
}

impl RedisBroker {
    pub async fn connect(cfg: RedisConfig) -> Result<Self, BrokerError> {
        let (client, conn) = client::connect_manager(&cfg).await.map_err(redis_err)?;
        let blocking = ConnectionManager::new_with_config(
            client.clone(),
            client::blocking_manager_config(&cfg),
        )
        .await
        .map_err(redis_err)?;
        Ok(Self {
            cfg,
            conn,
            blocking: tokio::sync::Mutex::new(blocking),
            client,
            brpop_margin: BRPOP_DEADLINE_MARGIN,
            cycle: std::sync::Mutex::new(Vec::new()),
        })
    }

    /// One connection attempt and a `PING`, without the connection manager's
    /// own retries (about 10 s of backoff): for a caller that retries itself.
    pub async fn probe(cfg: &RedisConfig) -> Result<(), BrokerError> {
        let client = client::open(&cfg.url).map_err(redis_err)?;
        let mut conn = client
            .get_multiplexed_async_connection_with_config(&client::connection_config(cfg))
            .await
            .map_err(redis_err)?;
        let _: String = redis::cmd("PING")
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(())
    }

    /// Test hook: override the BRPOP deadline margin (production default 10s).
    #[doc(hidden)]
    pub fn with_brpop_deadline_margin(mut self, margin: Duration) -> Self {
        self.brpop_margin = margin;
        self
    }

    async fn brpop(
        &self,
        keys: &[String],
        timeout: Duration,
    ) -> Result<Option<(String, Vec<u8>)>, BrpopError> {
        let timeout = timeout.max(MIN_BRPOP_TIMEOUT);
        let deadline = timeout + self.brpop_margin;
        let mut conn = self.blocking.lock().await;
        let mut cmd = redis::cmd("BRPOP");
        cmd.arg(keys).arg(timeout.as_secs_f64());
        let pop = cmd.query_async(&mut *conn);
        match tokio::time::timeout(deadline, pop).await {
            Ok(r) => r.map_err(BrpopError::Redis),
            Err(_) => {
                // Lazy: connecting now could stall on the same dead link; the next
                // BRPOP connects (bounded by the connection timeout).
                *conn = ConnectionManager::new_lazy_with_config(
                    self.client.clone(),
                    client::blocking_manager_config(&self.cfg),
                )
                .map_err(BrpopError::Redis)?;
                Err(BrpopError::Deadline(deadline))
            }
        }
    }

    async fn record(&self, tag: &str, value: &str) -> Result<(), RedisError> {
        let mut conn = self.conn.clone();
        let mut last = None;
        for _ in 0..RECORD_ATTEMPTS {
            let res: Result<RValue, _> = redis::pipe()
                .atomic()
                .zadd(UNACKED_INDEX, tag, now_secs())
                .ignore()
                .hset(UNACKED, tag, value)
                .ignore()
                .query_async(&mut conn)
                .await;
            match res {
                Ok(_) => return Ok(()),
                Err(e) => last = Some(e),
            }
        }
        Err(last.expect("at least one attempt"))
    }

    /// Pop one message and record it as unacked, like kombu's `_brpop_read` plus
    /// `QoS.append`. Kept as one unit so an atomic (Lua) pop can replace it.
    ///
    /// Not cancel-safe: dropping the future after the server pops loses the message.
    async fn pop_and_record(
        &self,
        keys: &[String],
        timeout: Duration,
    ) -> Result<Option<Popped>, BrokerError> {
        let popped = match self.brpop(keys, timeout).await {
            Ok(p) => p,
            // The manager reconnects in the background; one retry rides over a drop.
            Err(BrpopError::Redis(e)) if e.is_connection_dropped() || e.is_io_error() => {
                warn!(error = %e, "BRPOP connection lost; retrying once");
                self.brpop(keys, timeout).await.map_err(brpop_err)?
            }
            Err(e) => return Err(brpop_err(e)),
        };
        let Some((key, raw)) = popped else {
            return Ok(None);
        };
        let queue = queue_of_key(&key, &self.cfg).to_string();

        let payload: Value = match serde_json::from_slice(&raw) {
            Ok(v) => v,
            Err(e) => {
                error!(queue, error = %e, "dropping undecodable message (not JSON)");
                return Ok(Some(Popped::Dropped { queue }));
            }
        };
        let Some(tag) = payload["properties"]["delivery_tag"]
            .as_str()
            .filter(|t| !t.is_empty())
        else {
            error!(
                queue,
                task_id = task_id(&payload),
                "dropping message without a non-empty properties.delivery_tag"
            );
            return Ok(Some(Popped::Dropped { queue }));
        };
        let tag = tag.to_string();

        let value = unacked_value(&raw, &payload, &queue);
        if let Err(e) = self.record(&tag, &value).await {
            error!(
                queue, tag, task_id = task_id(&payload), error = %e,
                "message popped but its unacked record failed; it is lost"
            );
            return Err(redis_err(e));
        }
        Ok(Some(Popped::Recorded {
            queue,
            tag,
            payload,
            raw,
        }))
    }
}

#[async_trait]
impl Broker for RedisBroker {
    /// Callers must back off on `Err` (no tight retry loop) and must not cancel a
    /// `receive` mid-flight (e.g. in a `select!`): a message the server already
    /// popped would be lost. Use a short `timeout` to stay responsive instead.
    async fn receive(
        &self,
        queues: &[String],
        timeout: Duration,
    ) -> Result<Option<Delivery>, BrokerError> {
        let keys = {
            let mut cycle = self.cycle.lock().expect("cycle lock");
            reconcile(&mut cycle, queues);
            brpop_keys(&cycle, &self.cfg)
        };
        let Some(popped) = self.pop_and_record(&keys, timeout).await? else {
            return Ok(None);
        };
        let queue = match &popped {
            Popped::Recorded { queue, .. } | Popped::Dropped { queue } => queue.clone(),
        };
        rotate(&mut self.cycle.lock().expect("cycle lock"), &queue);

        let Popped::Recorded {
            queue,
            tag,
            payload,
            raw,
        } = popped
        else {
            return Ok(None);
        };
        match parse_envelope(&raw) {
            Ok((envelope, message)) => Ok(Some(Delivery {
                tag: DeliveryTag(tag),
                queue,
                envelope,
                message,
            })),
            Err(e) => {
                error!(
                    queue, tag, task_id = task_id(&payload), error = %e,
                    "dropping unparseable task message"
                );
                // Ack so the visibility sweep never restores it: a poison message must not loop.
                self.ack(&DeliveryTag(tag)).await?;
                Ok(None)
            }
        }
    }

    async fn ack(&self, tag: &DeliveryTag) -> Result<(), BrokerError> {
        let mut conn = self.conn.clone();
        let _: RValue = redis::pipe()
            .atomic()
            .zrem(UNACKED_INDEX, &tag.0)
            .ignore()
            .hdel(UNACKED, &tag.0)
            .ignore()
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        Ok(())
    }

    /// kombu `restore_by_tag(tag, leftmost=False)`, as used by `restore_unacked` at
    /// warm shutdown: `RPUSH` back with `redelivered` set. A tag with no record
    /// (already acked or restored by another worker) is a no-op.
    async fn restore(&self, tag: &DeliveryTag) -> Result<(), BrokerError> {
        let mut tx = self.transaction_conn().await?;
        // Uncapped like kombu's `client.transaction`: a contended restore at warm
        // shutdown must not leave the message waiting a whole visibility timeout.
        restore::restore_by_tag(&mut tx, &tag.0, &self.cfg, None, false)
            .await
            .map_err(restore_err)?;
        Ok(())
    }

    /// kombu `QoS.reject(tag, requeue=True)`: `restore_by_tag(tag, leftmost=True)`,
    /// so `LPUSH`, behind what is waiting.
    async fn requeue(&self, tag: &DeliveryTag) -> Result<(), BrokerError> {
        let mut tx = self.transaction_conn().await?;
        restore::restore_by_tag(&mut tx, &tag.0, &self.cfg, None, true)
            .await
            .map_err(restore_err)?;
        Ok(())
    }

    /// Like [`Broker::restore`] for each tag, over one transaction connection
    /// (replaced after a tag fails or takes longer than `per_tag`, since its
    /// `WATCH` state is then unknown).
    async fn restore_many(
        &self,
        tags: &[DeliveryTag],
        per_tag: Duration,
    ) -> Vec<Result<(), BrokerError>> {
        let mut out = Vec::with_capacity(tags.len());
        let mut tx: Option<MultiplexedConnection> = None;
        for tag in tags {
            let one = async {
                let conn = match &mut tx {
                    Some(conn) => conn,
                    None => tx.insert(self.transaction_conn().await?),
                };
                restore::restore_by_tag(conn, &tag.0, &self.cfg, None, false)
                    .await
                    .map(|_| ())
                    .map_err(restore_err)
            };
            let r = match tokio::time::timeout(per_tag, one).await {
                Ok(r) => r,
                Err(_) => Err(BrokerError::Message(format!(
                    "restoring {} timed out after {per_tag:?}",
                    tag.0
                ))),
            };
            if r.is_err() {
                tx = None;
            }
            out.push(r);
        }
        out
    }

    /// kombu `QoS.restore_visible(num=10)`. Returns the number of messages pushed
    /// back; `Ok(0)` without touching anything when another worker holds the mutex.
    async fn restore_visible(&self) -> Result<usize, BrokerError> {
        let mut conn = self.conn.clone();
        let token = uuid::Uuid::new_v4().to_string();
        if !restore::acquire_mutex(&mut conn, &token)
            .await
            .map_err(redis_err)?
        {
            return Ok(0);
        }
        let swept = self.sweep().await;
        if let Err(e) = restore::release_mutex(&mut conn, &token).await {
            // It expires on its own after `unacked_mutex_expire`.
            warn!(error = %e, "could not release unacked_mutex");
        }
        swept
    }
}

impl RedisBroker {
    /// A connection of its own for `WATCH`/`MULTI`/`EXEC`. Never the shared
    /// `ConnectionManager`: other commands would interleave with the transaction,
    /// and a silent reconnect would drop the `WATCH` and let `EXEC` run unguarded.
    async fn transaction_conn(&self) -> Result<MultiplexedConnection, BrokerError> {
        self.client
            .get_multiplexed_async_connection_with_config(&client::connection_config(&self.cfg))
            .await
            .map_err(redis_err)
    }

    /// The body of `restore_visible`, run while holding `unacked_mutex`.
    async fn sweep(&self) -> Result<usize, BrokerError> {
        let mut conn = self.conn.clone();
        let tags = restore::visible_tags(&mut conn, &self.cfg)
            .await
            .map_err(redis_err)?;
        if tags.is_empty() {
            return Ok(0);
        }
        let mut tx = self.transaction_conn().await?;
        let mut restored = 0;
        for tag in &tags {
            let attempts = Some(restore::SWEEP_ATTEMPTS);
            match restore::restore_by_tag(&mut tx, tag, &self.cfg, attempts, false).await {
                Ok(true) => restored += 1,
                Ok(false) => {}
                // A busy `unacked` hash, not a failure: leave the tag for the next
                // sweep and go on with the rest.
                Err(e @ RestoreError::Contended { .. }) => {
                    warn!(error = %e, "skipping contended unacked tag until the next sweep");
                }
                Err(e) => return Err(restore_err(e)),
            }
        }
        Ok(restored)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(names: &[&str]) -> Vec<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn rotate_moves_last_used_to_end() {
        let mut c = v(&["a", "b", "c"]);
        rotate(&mut c, "a");
        assert_eq!(c, v(&["b", "c", "a"]));
        rotate(&mut c, "c");
        assert_eq!(c, v(&["b", "a", "c"]));
        rotate(&mut c, "zzz");
        assert_eq!(c, v(&["b", "a", "c"]));
    }

    #[test]
    fn reconcile_keeps_order_for_same_set() {
        let mut c = v(&["b", "a"]);
        reconcile(&mut c, &v(&["a", "b"]));
        assert_eq!(c, v(&["b", "a"]));
        reconcile(&mut c, &v(&["a", "c"]));
        assert_eq!(c, v(&["a", "c"]));
    }

    #[test]
    fn unacked_value_nests_payload() {
        let raw =
            br#"{"properties": {"delivery_info": {"exchange": "", "routing_key": "celery"}}}"#;
        let p: Value = serde_json::from_slice(raw).unwrap();
        let s = unacked_value(raw, &p, "celery");
        let back: Value = serde_json::from_str(&s).unwrap();
        assert_eq!(back, serde_json::json!([p, "", "celery"]));
    }
}
