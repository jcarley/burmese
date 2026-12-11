//! Burmese's own per-task lifecycle records.
//!
//! Hash `burmese:task:<id>` holds the record, zset `burmese:tasks` indexes task ids
//! by last-update epoch ms, and zset `burmese:tasks:<BUCKET>` the ids in each
//! [`TaskBucket`] the same way, for the dashboard's filters. String
//! `burmese:worker:<hostname>` (with a TTL) holds a live worker's heartbeat and
//! set `burmese:workers` names them. The merge runs in one Lua script so concurrent workers
//! recording the same id cannot interleave a read-modify-write. The merge rules
//! mirror `burmese_core::memory::MemoryStateStore`.
use crate::RedisConfig;
use async_trait::async_trait;
use burmese_core::result::ExceptionInfo;
use burmese_core::state::{TaskBucket, TaskState};
use burmese_core::traits::{
    RetryClaim, StoreError, TaskEvent, TaskEventKind, TaskRecord, TaskStateStore, WorkerInfo,
    WorkerRegistry,
};
use chrono::{DateTime, SecondsFormat, Utc};
use redis::aio::ConnectionManager;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::time::Duration;

const TASKS_INDEX: &str = "burmese:tasks";

/// KEYS[1] = record hash, KEYS[2] = index zset (bucket sets are `KEYS[2]:<BUCKET>`).
/// ARGV: [1] event JSON, [2] record ttl secs, [3] now ms, [4] trim cutoff ms, [5] task id,
/// [6..] every bucket name.
const MERGE: &str = r#"
local ev = cjson.decode(ARGV[1])
local h = KEYS[1]
local function has(v) return v ~= nil and v ~= cjson.null end
local function keep_or_set(field, v)
  if has(v) then redis.call('HSET', h, field, v) end
end
local function set_or_clear(field, v)
  if has(v) then redis.call('HSET', h, field, v) else redis.call('HDEL', h, field) end
end
-- Mirrors TaskBucket::of.
local function bucket()
  local st = redis.call('HGET', h, 'state')
  if st == 'RECEIVED' and redis.call('HEXISTS', h, 'eta') == 1 then
    if (tonumber(redis.call('HGET', h, 'retries')) or 0) > 0 then return 'RETRY' end
    return 'SCHEDULED'
  end
  if st == 'RECEIVED' or st == 'STARTED' then return 'RUNNING' end
  return st
end

local kind = ev.kind
local old = nil
if redis.call('EXISTS', h) == 1 then
  -- Queued never changes a record, not even its last-update time.
  if kind == 'queued' then return 0 end
  old = bucket()
else
  redis.call('HSET', h, 'task_id', ARGV[5], 'state', 'PENDING', 'retries', 0)
end

if kind == 'queued' then
  keep_or_set('name', ev.name)
  keep_or_set('queue', ev.queue)
  keep_or_set('args_repr', ev.args_repr)
  keep_or_set('kwargs_repr', ev.kwargs_repr)
  keep_or_set('retries', ev.retries)
  keep_or_set('eta', ev.eta)
elseif kind == 'received' then
  redis.call('HSET', h, 'state', 'RECEIVED', 'received_at', ev.at)
  set_or_clear('eta', ev.eta)
  keep_or_set('name', ev.name)
  keep_or_set('queue', ev.queue)
  keep_or_set('args_repr', ev.args_repr)
  keep_or_set('kwargs_repr', ev.kwargs_repr)
  keep_or_set('worker', ev.worker)
  if has(ev.retries) then
    local cur = tonumber(redis.call('HGET', h, 'retries')) or 0
    if ev.retries > cur then redis.call('HSET', h, 'retries', ev.retries) end
  end
elseif kind == 'started' then
  redis.call('HSET', h, 'state', 'STARTED', 'started_at', ev.at)
  keep_or_set('worker', ev.worker)
elseif kind == 'retried' and has(ev.retries)
    and (tonumber(redis.call('HGET', h, 'retries')) or 0) > ev.retries then
  -- A late Retried: a newer attempt was already received (maybe finished).
  -- It only counts the retry; the record stays on the newer attempt.
  local cur = tonumber(redis.call('HGET', h, 'retries')) or 0
  if ev.retries + 1 > cur then redis.call('HSET', h, 'retries', ev.retries + 1) end
else
  local states = {succeeded='SUCCESS', failed='FAILURE', retried='RETRY', revoked='REVOKED'}
  redis.call('HSET', h, 'state', states[kind], 'finished_at', ev.at)
  set_or_clear('result_repr', ev.result_repr)
  set_or_clear('exception', ev.exception)
  set_or_clear('traceback', ev.traceback)
  set_or_clear('envelope', ev.envelope)
  if kind == 'retried' then
    -- Order-independent (R14): retries = max(existing, event.retries + 1).
    if has(ev.retries) then
      local cur = tonumber(redis.call('HGET', h, 'retries')) or 0
      if ev.retries + 1 > cur then redis.call('HSET', h, 'retries', ev.retries + 1) end
    else
      redis.call('HINCRBY', h, 'retries', 1)
    end
  end
end

local new = bucket()
if old and old ~= new then redis.call('ZREM', KEYS[2] .. ':' .. old, ARGV[5]) end
redis.call('ZADD', KEYS[2] .. ':' .. new, ARGV[3], ARGV[5])
redis.call('EXPIRE', h, ARGV[2])
redis.call('ZADD', KEYS[2], ARGV[3], ARGV[5])
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', '(' .. ARGV[4])
for i = 6, #ARGV do
  redis.call('ZREMRANGEBYSCORE', KEYS[2] .. ':' .. ARGV[i], '-inf', '(' .. ARGV[4])
end
return 1
"#;

/// Move a record that has a stored envelope from state/bucket ARGV[3] to
/// ARGV[4] (FAILURE <-> PENDING: the state and bucket names are the same);
/// returns `[queue, envelope]`, or nil if the record is not in ARGV[3].
/// KEYS[1] = record hash, KEYS[2] = index zset. ARGV: [1] task id, [2] now ms.
const MOVE: &str = r#"
local h = KEYS[1]
if redis.call('HGET', h, 'state') ~= ARGV[3] or redis.call('HEXISTS', h, 'envelope') == 0 then
  return false
end
redis.call('HSET', h, 'state', ARGV[4])
redis.call('ZREM', KEYS[2] .. ':' .. ARGV[3], ARGV[1])
redis.call('ZADD', KEYS[2] .. ':' .. ARGV[4], ARGV[2], ARGV[1])
redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
return redis.call('HMGET', h, 'queue', 'envelope')
"#;

const WORKERS: &str = "burmese:workers";

fn worker_key(hostname: &str) -> String {
    format!("burmese:worker:{hostname}")
}

pub struct RedisStateStore {
    cfg: RedisConfig,
    conn: ConnectionManager,
    script: redis::Script,
    move_script: redis::Script,
}

fn redis_err(e: redis::RedisError) -> StoreError {
    StoreError::Message(format!("redis: {e}"))
}

fn record_key(task_id: &str) -> String {
    format!("burmese:task:{task_id}")
}

fn kind_str(k: TaskEventKind) -> &'static str {
    match k {
        TaskEventKind::Queued => "queued",
        TaskEventKind::Received => "received",
        TaskEventKind::Started => "started",
        TaskEventKind::Succeeded => "succeeded",
        TaskEventKind::Failed => "failed",
        TaskEventKind::Retried => "retried",
        TaskEventKind::Revoked => "revoked",
    }
}

fn fmt_time(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Nanos, true)
}

fn parse_exception(raw: &str) -> Result<ExceptionInfo, StoreError> {
    let bad = |what: &str| StoreError::Message(format!("corrupt exception field: {what}"));
    let v: Value = serde_json::from_str(raw).map_err(|e| bad(&e.to_string()))?;
    Ok(ExceptionInfo {
        exc_type: v["exc_type"]
            .as_str()
            .ok_or_else(|| bad("exc_type"))?
            .into(),
        exc_message: v["exc_message"]
            .as_array()
            .ok_or_else(|| bad("exc_message"))?
            .clone(),
        exc_module: v["exc_module"]
            .as_str()
            .ok_or_else(|| bad("exc_module"))?
            .into(),
    })
}

/// Index entries last updated before this are trimmed (their records expired).
/// Saturating: a huge `record_expires` must not overflow.
fn cutoff_ms(now_ms: i64, ttl_secs: u64) -> i64 {
    let ttl_ms = i64::try_from(ttl_secs)
        .unwrap_or(i64::MAX)
        .saturating_mul(1000);
    now_ms.saturating_sub(ttl_ms)
}

impl RedisStateStore {
    fn ttl_secs(&self) -> u64 {
        self.cfg.record_expires.as_secs().max(1)
    }

    pub async fn connect(cfg: RedisConfig) -> Result<Self, StoreError> {
        let (_, conn) = crate::client::connect_manager(&cfg)
            .await
            .map_err(redis_err)?;
        Ok(Self {
            cfg,
            conn,
            script: redis::Script::new(MERGE),
            move_script: redis::Script::new(MOVE),
        })
    }

    /// Run [`MOVE`] for `task_id` from bucket `from` to `to`.
    async fn move_record(
        &self,
        task_id: &str,
        from: TaskBucket,
        to: TaskBucket,
    ) -> Result<Option<(Option<String>, Option<String>)>, StoreError> {
        let mut conn = self.conn.clone();
        self.move_script
            .key(record_key(task_id))
            .key(TASKS_INDEX)
            .arg(task_id)
            .arg(Utc::now().timestamp_millis())
            .arg(from.as_str())
            .arg(to.as_str())
            .invoke_async(&mut conn)
            .await
            .map_err(redis_err)
    }
}

#[async_trait]
impl TaskStateStore for RedisStateStore {
    async fn record(&self, e: &TaskEvent) -> Result<(), StoreError> {
        let event = json!({
            "kind": kind_str(e.kind),
            "at": fmt_time(e.at),
            "name": e.name,
            "queue": e.queue,
            "worker": e.worker,
            "args_repr": e.args_repr,
            "kwargs_repr": e.kwargs_repr,
            "retries": e.retries,
            "eta": e.eta.map(fmt_time),
            "result_repr": e.result_repr,
            "exception": e.exception.as_ref().map(|x| x.to_json().to_string()),
            "traceback": e.traceback,
            "envelope": e.envelope.as_ref().map(Value::to_string),
        });
        let ttl_secs = self.ttl_secs();
        let now_ms = Utc::now().timestamp_millis();
        let cutoff_ms = cutoff_ms(now_ms, ttl_secs);

        let mut conn = self.conn.clone();
        let mut call = self.script.key(record_key(&e.task_id));
        call.key(TASKS_INDEX)
            .arg(event.to_string())
            .arg(ttl_secs)
            .arg(now_ms)
            .arg(cutoff_ms)
            .arg(&e.task_id);
        for b in TaskBucket::ALL {
            call.arg(b.as_str());
        }
        let _: i64 = call.invoke_async(&mut conn).await.map_err(redis_err)?;
        Ok(())
    }

    async fn list(
        &self,
        bucket: Option<TaskBucket>,
        offset: usize,
        limit: usize,
    ) -> Result<(usize, Vec<TaskRecord>), StoreError> {
        let key = bucket.map_or_else(|| TASKS_INDEX.to_string(), bucket_key);
        let cutoff = cutoff_ms(Utc::now().timestamp_millis(), self.ttl_secs());
        let mut conn = self.conn.clone();
        // Trimmed here too: the writes that trim may have stopped (no worker).
        let (total, ids): (usize, Vec<String>) = redis::pipe()
            .cmd("ZREMRANGEBYSCORE")
            .arg(&key)
            .arg("-inf")
            .arg(format!("({cutoff}"))
            .ignore()
            .cmd("ZCARD")
            .arg(&key)
            .cmd("ZREVRANGE")
            .arg(&key)
            .arg(offset)
            .arg((offset + limit.max(1)) as i64 - 1)
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        if limit == 0 || ids.is_empty() {
            return Ok((total, vec![]));
        }
        let hashes = read_records(&mut conn, &ids).await?;
        let mut records = Vec::with_capacity(ids.len());
        for (id, f) in ids.iter().zip(&hashes) {
            match parse_record(id, f) {
                // A worker without bucket sets can leave a record in a stale one.
                Ok(Some(r)) if bucket.is_none_or(|b| r.bucket() == b) => records.push(r),
                Ok(_) => {} // expired since the index was read, or moved on
                Err(e) => tracing::warn!("task record {id} skipped: {e}"),
            }
        }
        Ok((total, records))
    }

    async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, StoreError> {
        let mut conn = self.conn.clone();
        let mut hashes = read_records(&mut conn, &[task_id.to_string()]).await?;
        parse_record(task_id, &hashes.remove(0))
    }

    async fn claim_retry(&self, task_id: &str) -> Result<Option<RetryClaim>, StoreError> {
        let Some((queue, envelope)) = self
            .move_record(task_id, TaskBucket::Failure, TaskBucket::Pending)
            .await?
        else {
            return Ok(None);
        };
        let envelope = serde_json::from_str(envelope.as_deref().unwrap_or_default())
            .map_err(|e| StoreError::Message(format!("corrupt envelope of {task_id}: {e}")))?;
        Ok(Some(RetryClaim {
            queue: queue.unwrap_or_default(),
            envelope,
        }))
    }

    async fn unclaim_retry(&self, task_id: &str) -> Result<(), StoreError> {
        self.move_record(task_id, TaskBucket::Pending, TaskBucket::Failure)
            .await?;
        Ok(())
    }

    async fn delete(&self, task_id: &str) -> Result<bool, StoreError> {
        let mut conn = self.conn.clone();
        let mut pipe = redis::pipe();
        pipe.atomic().cmd("DEL").arg(record_key(task_id));
        pipe.cmd("ZREM").arg(TASKS_INDEX).arg(task_id).ignore();
        for b in TaskBucket::ALL {
            pipe.cmd("ZREM").arg(bucket_key(b)).arg(task_id).ignore();
        }
        let (deleted,): (usize,) = pipe.query_async(&mut conn).await.map_err(redis_err)?;
        Ok(deleted > 0)
    }
}

#[async_trait]
impl WorkerRegistry for RedisStateStore {
    async fn heartbeat(&self, w: &WorkerInfo, ttl: Duration) -> Result<(), StoreError> {
        let info = json!({
            "hostname": w.hostname,
            "pid": w.pid,
            "concurrency": w.concurrency,
            "processes": w.processes,
            "threads": w.threads,
            "queues": w.queues,
            "started_at": fmt_time(w.started_at),
            "last_seen": fmt_time(w.last_seen),
        });
        let mut conn = self.conn.clone();
        redis::pipe()
            .atomic()
            .cmd("SET")
            .arg(worker_key(&w.hostname))
            .arg(info.to_string())
            .arg("EX")
            .arg(ttl.as_secs().max(1))
            .ignore()
            .cmd("SADD")
            .arg(WORKERS)
            .arg(&w.hostname)
            .ignore()
            .query_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn deregister(&self, hostname: &str) -> Result<(), StoreError> {
        let mut conn = self.conn.clone();
        redis::pipe()
            .atomic()
            .cmd("DEL")
            .arg(worker_key(hostname))
            .ignore()
            .cmd("SREM")
            .arg(WORKERS)
            .arg(hostname)
            .ignore()
            .query_async::<()>(&mut conn)
            .await
            .map_err(redis_err)
    }

    async fn workers(&self) -> Result<Vec<WorkerInfo>, StoreError> {
        let mut conn = self.conn.clone();
        let mut names: Vec<String> = redis::cmd("SMEMBERS")
            .arg(WORKERS)
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        if names.is_empty() {
            return Ok(vec![]);
        }
        names.sort();
        let keys: Vec<String> = names.iter().map(|h| worker_key(h)).collect();
        let infos: Vec<Option<String>> = redis::cmd("MGET")
            .arg(&keys)
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        let mut live = Vec::new();
        let mut gone = Vec::new();
        for (name, info) in names.iter().zip(infos) {
            match info.as_deref().map(parse_worker) {
                Some(Some(w)) => live.push(w),
                Some(None) => tracing::warn!("worker record {name} skipped: corrupt"),
                // Its heartbeat expired: the worker died without deregistering.
                None => gone.push(name),
            }
        }
        if !gone.is_empty() {
            let _: Result<(), _> = redis::cmd("SREM")
                .arg(WORKERS)
                .arg(&gone)
                .query_async(&mut conn)
                .await;
        }
        Ok(live)
    }
}

fn parse_worker(raw: &str) -> Option<WorkerInfo> {
    let v: Value = serde_json::from_str(raw).ok()?;
    let n = |k: &str| v[k].as_u64();
    let t = |k: &str| {
        DateTime::parse_from_rfc3339(v[k].as_str()?)
            .ok()
            .map(|d| d.with_timezone(&Utc))
    };
    Some(WorkerInfo {
        hostname: v["hostname"].as_str()?.into(),
        pid: u32::try_from(n("pid")?).ok()?,
        concurrency: n("concurrency")? as usize,
        processes: n("processes")? as usize,
        threads: n("threads")? as usize,
        queues: v["queues"]
            .as_array()?
            .iter()
            .filter_map(|q| q.as_str().map(String::from))
            .collect(),
        started_at: t("started_at")?,
        last_seen: t("last_seen")?,
    })
}

/// Every record field but `envelope`, which can be as big as the task's
/// arguments: records are read without it, and only whether it is there.
const RECORD_FIELDS: [&str; 15] = [
    "task_id",
    "state",
    "name",
    "queue",
    "worker",
    "args_repr",
    "kwargs_repr",
    "retries",
    "eta",
    "received_at",
    "started_at",
    "finished_at",
    "result_repr",
    "exception",
    "traceback",
];

/// The fields of each of `ids`' records (empty for a missing one), with an
/// empty `envelope` entry standing in for a stored envelope.
async fn read_records(
    conn: &mut ConnectionManager,
    ids: &[String],
) -> Result<Vec<HashMap<String, String>>, StoreError> {
    let mut pipe = redis::pipe();
    for id in ids {
        pipe.cmd("HMGET")
            .arg(record_key(id))
            .arg(&RECORD_FIELDS[..]);
        pipe.cmd("HEXISTS").arg(record_key(id)).arg("envelope");
    }
    let replies: Vec<(Vec<Option<String>>, bool)> =
        pipe.query_async(conn).await.map_err(redis_err)?;
    Ok(replies
        .into_iter()
        .map(|(values, has_envelope)| {
            let mut f: HashMap<String, String> = RECORD_FIELDS
                .iter()
                .zip(values)
                .filter_map(|(k, v)| Some(((*k).to_string(), v?)))
                .collect();
            if has_envelope && !f.is_empty() {
                f.insert("envelope".into(), String::new());
            }
            f
        })
        .collect())
}

fn bucket_key(b: TaskBucket) -> String {
    format!("{TASKS_INDEX}:{}", b.as_str())
}

/// The record in hash fields `f`; `None` when the hash is empty (no record).
fn parse_record(
    task_id: &str,
    f: &HashMap<String, String>,
) -> Result<Option<TaskRecord>, StoreError> {
    if f.is_empty() {
        return Ok(None);
    }
    let corrupt = |what: &str| StoreError::Message(format!("corrupt task record: {what}"));
    let time = |k: &str| -> Result<Option<DateTime<Utc>>, StoreError> {
        f.get(k)
            .map(|s| {
                DateTime::parse_from_rfc3339(s)
                    .map(|d| d.with_timezone(&Utc))
                    .map_err(|_| corrupt(k))
            })
            .transpose()
    };
    let text = |k: &str| f.get(k).cloned();
    Ok(Some(TaskRecord {
        task_id: f.get("task_id").cloned().unwrap_or_else(|| task_id.into()),
        state: f
            .get("state")
            .and_then(|s| TaskState::parse(s))
            .ok_or_else(|| corrupt("state"))?,
        name: text("name"),
        queue: text("queue"),
        worker: text("worker"),
        args_repr: text("args_repr"),
        kwargs_repr: text("kwargs_repr"),
        retries: f
            .get("retries")
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| corrupt("retries"))?,
        eta: time("eta")?,
        received_at: time("received_at")?,
        started_at: time("started_at")?,
        finished_at: time("finished_at")?,
        result_repr: text("result_repr"),
        exception: f.get("exception").map(|s| parse_exception(s)).transpose()?,
        traceback: text("traceback"),
        has_envelope: f.contains_key("envelope"),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cutoff_saturates() {
        assert_eq!(cutoff_ms(10_000, 3), 7_000);
        assert_eq!(cutoff_ms(10_000, u64::MAX), i64::MIN + 10_001);
        assert_eq!(cutoff_ms(10_000, i64::MAX as u64 / 10), i64::MIN + 10_001);
    }
}
