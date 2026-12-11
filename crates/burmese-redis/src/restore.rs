//! kombu-compatible restore of unacked messages and the visibility-timeout sweep.
//!
//! Mirrors kombu 5.7's `QoS.restore_by_tag`, `Channel._do_restore_message` and
//! `QoS.restore_visible`. The `unacked*` keys are shared with every Celery and
//! Burmese worker on the broker, so each restore is an optimistic transaction
//! (`WATCH unacked` / `HGET` / `MULTI` / `ZREM` / `HDEL` / `RPUSH` / `EXEC`) exactly
//! like kombu's `client.transaction(fn, 'unacked')`: a concurrent ack or restore
//! of the same tag aborts the `EXEC`, so a message is never pushed twice.
use crate::RedisConfig;
use crate::keys::{UNACKED, UNACKED_INDEX, queue_for_priority};
use redis::aio::{ConnectionLike, MultiplexedConnection};
use redis::{AsyncCommands, RedisError, Value as RValue};
use serde_json::Value;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{error, warn};

/// kombu `unacked_mutex_key`.
pub(crate) const UNACKED_MUTEX: &str = "unacked_mutex";
/// kombu `unacked_mutex_expire` (seconds).
const UNACKED_MUTEX_EXPIRE_SECS: u64 = 300;
/// kombu `restore_visible(num=10)`: tags restored per sweep.
const SWEEP_BATCH: isize = 10;
/// `EXEC` attempts per tag in a sweep before skipping it until the next sweep.
/// `WATCH unacked` covers the whole hash, so any receive/ack by any worker aborts.
pub(crate) const SWEEP_ATTEMPTS: usize = 5;
/// kombu `virtual.Channel` `min_priority` / `max_priority` / `default_priority`.
const MIN_PRIORITY: i64 = 0;
const MAX_PRIORITY: i64 = 9;
const DEFAULT_PRIORITY: i64 = 0;

/// redis-py `Lock.release`: delete the mutex only if we still own it.
const RELEASE_MUTEX: &str = r#"
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
end
return 0
"#;

/// Error from a restore. Redis errors abort without removing anything.
#[derive(Debug)]
pub(crate) enum RestoreError {
    Redis(RedisError),
    /// Every one of the allowed `EXEC`s aborted; the record was left in place.
    Contended {
        tag: String,
        attempts: usize,
    },
}

impl From<RedisError> for RestoreError {
    fn from(e: RedisError) -> Self {
        Self::Redis(e)
    }
}

impl std::fmt::Display for RestoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Redis(e) => write!(f, "redis: {e}"),
            Self::Contended { tag, attempts } => write!(
                f,
                "restore of {tag} aborted {attempts} times by concurrent changes"
            ),
        }
    }
}

/// kombu `_get_message_priority(payload, reverse=False)`: `int(properties.priority)`
/// clamped to `[0, 9]`, or 0 when missing or not an integer.
pub(crate) fn message_priority(payload: &Value) -> u8 {
    let p = &payload["properties"]["priority"];
    let pri = match p {
        // Python `int(True)` is 1.
        Value::Bool(b) => Some(i64::from(*b)),
        // `int(4.9)` truncates toward zero.
        Value::Number(n) => n
            .as_i64()
            .or_else(|| n.as_u64().map(|_| i64::MAX))
            .or_else(|| n.as_f64().filter(|f| f.is_finite()).map(|f| f as i64)),
        // `int("7")` parses; `int("7.5")` raises ValueError.
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    };
    let pri = pri.map_or(DEFAULT_PRIORITY, |p| p.clamp(MIN_PRIORITY, MAX_PRIORITY));
    pri as u8
}

/// kombu `_do_restore_message` flags. Like kombu's `KeyError` guard, a missing
/// `headers` skips both flags; a missing `delivery_info` skips only the second.
fn mark_redelivered(payload: &mut Value) {
    let Some(headers) = payload.get_mut("headers").and_then(Value::as_object_mut) else {
        return;
    };
    headers.insert("redelivered".into(), Value::Bool(true));
    if let Some(info) = payload
        .get_mut("properties")
        .and_then(|p| p.get_mut("delivery_info"))
        .and_then(Value::as_object_mut)
    {
        info.insert("redelivered".into(), Value::Bool(true));
    }
}

/// Decode an `unacked` record (`json([payload, exchange, routing_key])`) into the
/// list key and body to push back, or `None` (logged) when it cannot be restored.
fn plan_push(tag: &str, record: &str, cfg: &RedisConfig) -> Option<(String, String)> {
    let parsed: Value = match serde_json::from_str(record) {
        Ok(v) => v,
        Err(e) => {
            error!(tag, error = %e, "could not restore message: unacked record is not JSON; dropping it");
            return None;
        }
    };
    let Some([payload, exchange, routing_key]) = parsed.as_array().map(Vec::as_slice) else {
        error!(
            tag,
            record,
            "could not restore message: unacked record is not [payload, exchange, routing_key]; dropping it"
        );
        return None;
    };
    let (Some(exchange), Some(routing_key)) = (exchange.as_str(), routing_key.as_str()) else {
        error!(
            tag,
            record, "could not restore message: exchange/routing_key are not strings; dropping it"
        );
        return None;
    };
    if !payload.is_object() {
        error!(
            tag,
            record, "could not restore message: payload is not an object; dropping it"
        );
        return None;
    }
    if !exchange.is_empty() {
        warn!(
            tag,
            exchange,
            routing_key,
            "only the default exchange is supported; restoring to the routing-key queue"
        );
    }
    let mut payload = payload.clone();
    mark_redelivered(&mut payload);
    let key = queue_for_priority(routing_key, message_priority(&payload), cfg);
    Some((key, payload.to_string()))
}

/// kombu `QoS.restore_by_tag(tag, leftmost)` on a connection nothing else uses
/// (`WATCH` state is per connection). `leftmost` pushes with `LPUSH` (consumed
/// last, as `reject(requeue=True)` does), else `RPUSH` (consumed next). Returns whether a message was pushed back.
///
/// `max_attempts: None` retries an aborted `EXEC` without a cap, like kombu's
/// `client.transaction`: each abort means another client wrote, so it is not a
/// livelock. `Some(n)` gives up with [`RestoreError::Contended`] after `n` aborts.
pub(crate) async fn restore_by_tag(
    conn: &mut MultiplexedConnection,
    tag: &str,
    cfg: &RedisConfig,
    max_attempts: Option<usize>,
    leftmost: bool,
) -> Result<bool, RestoreError> {
    let mut attempts = 0;
    while max_attempts.is_none_or(|max| attempts < max) {
        attempts += 1;
        let _: () = redis::cmd("WATCH").arg(UNACKED).query_async(conn).await?;
        let record: Option<String> = match conn.hget(UNACKED, tag).await {
            Ok(r) => r,
            Err(e) => {
                let _ = unwatch(conn).await;
                return Err(e.into());
            }
        };
        let push = record.and_then(|r| plan_push(tag, &r, cfg));

        let mut pipe = redis::pipe();
        pipe.atomic()
            .zrem(UNACKED_INDEX, tag)
            .ignore()
            .hdel(UNACKED, tag)
            .ignore();
        if let Some((key, body)) = &push {
            if leftmost {
                pipe.lpush(key, body).ignore();
            } else {
                pipe.rpush(key, body).ignore();
            }
        }
        // `EXEC` replies nil when a watched key changed: retry from `WATCH`.
        let committed: Option<()> = pipe.query_async(conn).await?;
        if committed.is_some() {
            return Ok(push.is_some());
        }
    }
    Err(RestoreError::Contended {
        tag: tag.to_string(),
        attempts,
    })
}

async fn unwatch(conn: &mut impl ConnectionLike) -> Result<(), RedisError> {
    redis::cmd("UNWATCH").query_async(conn).await
}

/// Epoch seconds, as kombu scores `unacked_index`.
pub(crate) fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

/// Try `SET unacked_mutex <token> NX EX 300`; `true` if we now hold it.
pub(crate) async fn acquire_mutex(
    conn: &mut impl ConnectionLike,
    token: &str,
) -> Result<bool, RedisError> {
    let reply: RValue = redis::cmd("SET")
        .arg(UNACKED_MUTEX)
        .arg(token)
        .arg("NX")
        .arg("EX")
        .arg(UNACKED_MUTEX_EXPIRE_SECS)
        .query_async(conn)
        .await?;
    Ok(!matches!(reply, RValue::Nil))
}

/// Compare-and-delete: a mutex that expired and was taken by someone else stays.
pub(crate) async fn release_mutex(
    conn: &mut impl ConnectionLike,
    token: &str,
) -> Result<(), RedisError> {
    let _: i64 = redis::Script::new(RELEASE_MUTEX)
        .key(UNACKED_MUTEX)
        .arg(token)
        .invoke_async(conn)
        .await?;
    Ok(())
}

/// Tags whose `unacked_index` score is older than the visibility timeout, newest
/// first, at most [`SWEEP_BATCH`]: `ZREVRANGEBYSCORE unacked_index <ceil> 0 LIMIT 0 10`.
pub(crate) async fn visible_tags(
    conn: &mut impl ConnectionLike,
    cfg: &RedisConfig,
) -> Result<Vec<String>, RedisError> {
    let ceil = now_secs() - cfg.visibility_timeout.as_secs_f64();
    redis::cmd("ZREVRANGEBYSCORE")
        .arg(UNACKED_INDEX)
        .arg(ceil)
        .arg(0)
        .arg("LIMIT")
        .arg(0)
        .arg(SWEEP_BATCH)
        .query_async(conn)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn pri(v: Value) -> u8 {
        message_priority(&json!({"properties": {"priority": v}}))
    }

    #[test]
    fn priority_matches_kombu_int_and_clamp() {
        assert_eq!(pri(json!(6)), 6);
        assert_eq!(pri(json!(42)), 9);
        assert_eq!(pri(json!(-1)), 0);
        assert_eq!(pri(json!(4.9)), 4);
        assert_eq!(pri(json!("7")), 7);
        assert_eq!(pri(json!("7.5")), 0);
        assert_eq!(pri(json!(null)), 0);
        assert_eq!(pri(json!(true)), 1);
        assert_eq!(pri(json!(u64::MAX)), 9);
        assert_eq!(message_priority(&json!({})), 0);
    }

    #[test]
    fn redelivered_flags_follow_kombu_keyerror_guard() {
        let mut full = json!({"headers": {}, "properties": {"delivery_info": {}}});
        mark_redelivered(&mut full);
        assert_eq!(
            full,
            json!({"headers": {"redelivered": true}, "properties": {"delivery_info": {"redelivered": true}}})
        );

        let mut no_info = json!({"headers": {}, "properties": {}});
        mark_redelivered(&mut no_info);
        assert_eq!(
            no_info,
            json!({"headers": {"redelivered": true}, "properties": {}})
        );

        let mut no_headers = json!({"properties": {"delivery_info": {}}});
        mark_redelivered(&mut no_headers);
        assert_eq!(no_headers, json!({"properties": {"delivery_info": {}}}));
    }

    #[test]
    fn plan_push_targets_routing_key_priority_list() {
        let cfg = RedisConfig::default();
        let rec =
            json!([{"headers": {}, "properties": {"priority": 6, "delivery_info": {}}}, "", "q"]);
        let (key, body) = plan_push("t", &rec.to_string(), &cfg).unwrap();
        assert_eq!(key, "q\x06\x166");
        let body: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(body["headers"]["redelivered"], true);
    }

    #[test]
    fn plan_push_rejects_malformed_records() {
        let cfg = RedisConfig::default();
        assert!(plan_push("t", "nope", &cfg).is_none());
        assert!(plan_push("t", "[1, 2]", &cfg).is_none());
        assert!(plan_push("t", r#"["x", "", "q"]"#, &cfg).is_none());
        assert!(plan_push("t", r#"[{}, 1, "q"]"#, &cfg).is_none());
    }
}
