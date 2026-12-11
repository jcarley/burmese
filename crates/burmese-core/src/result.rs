//! Celery result-backend metadata (`celery-task-meta-<id>` payload).
use crate::protocol::{ProtocolError, parse_time};
use crate::state::TaskState;
use chrono::{DateTime, SecondsFormat, Timelike, Utc};
use serde_json::{Map, Value, json};

/// `date_done` at the precision it is stored with (microseconds, like Python),
/// so a meta equals its own JSON round-trip on nanosecond clocks (Linux).
fn micros(t: DateTime<Utc>) -> DateTime<Utc> {
    t.with_nanosecond(t.timestamp_subsec_micros() * 1000)
        .unwrap_or(t)
}

/// Celery's JSON exception encoding.
#[derive(Debug, Clone, PartialEq)]
pub struct ExceptionInfo {
    pub exc_type: String,
    pub exc_message: Vec<Value>,
    pub exc_module: String,
}

impl ExceptionInfo {
    pub fn to_json(&self) -> Value {
        json!({
            "exc_type": self.exc_type,
            "exc_message": self.exc_message,
            "exc_module": self.exc_module,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ResultMeta {
    pub task_id: String,
    pub status: TaskState,
    /// A state outside Celery's built-in ones (`update_state(state="PROGRESS")`),
    /// written back as is. `status` is then `Started`: in progress, not ready.
    pub custom_status: Option<String>,
    pub result: Value,
    pub traceback: Option<String>,
    pub children: Vec<Value>,
    pub date_done: Option<DateTime<Utc>>,
    pub group_id: Option<String>,
    pub parent_id: Option<String>,
}

impl ResultMeta {
    fn base(task_id: String, status: TaskState, result: Value) -> Self {
        Self {
            task_id,
            status,
            custom_status: None,
            result,
            traceback: None,
            children: Vec::new(),
            date_done: None,
            group_id: None,
            parent_id: None,
        }
    }

    pub fn success(task_id: String, result: Value, now: DateTime<Utc>) -> Self {
        Self {
            date_done: Some(micros(now)),
            ..Self::base(task_id, TaskState::Success, result)
        }
    }

    pub fn failure(
        task_id: String,
        exc: ExceptionInfo,
        traceback: Option<String>,
        now: DateTime<Utc>,
    ) -> Self {
        Self {
            traceback,
            date_done: Some(micros(now)),
            ..Self::base(task_id, TaskState::Failure, exc.to_json())
        }
    }

    /// `track_started`: STARTED with the running process and worker, as
    /// Celery's tracer stores it. Not ready, so no `date_done`.
    pub fn started(task_id: String, pid: Option<u32>, hostname: &str) -> Self {
        Self::base(
            task_id,
            TaskState::Started,
            json!({"pid": pid, "hostname": hostname}),
        )
    }

    /// RETRY is not a ready state, so `date_done` stays `None`.
    pub fn retry(task_id: String, exc: ExceptionInfo, traceback: Option<String>) -> Self {
        Self {
            traceback,
            ..Self::base(task_id, TaskState::Retry, exc.to_json())
        }
    }

    pub fn revoked(task_id: String, now: DateTime<Utc>) -> Self {
        let exc = ExceptionInfo {
            exc_type: "TaskRevokedError".into(),
            exc_message: vec![json!("expired")],
            exc_module: "celery.exceptions".into(),
        };
        Self {
            date_done: Some(micros(now)),
            ..Self::base(task_id, TaskState::Revoked, exc.to_json())
        }
    }

    /// `date_done` is emitted as UTC, Python-isoformat style with microseconds
    /// (`YYYY-MM-DDTHH:MM:SS.ffffff+00:00`).
    pub fn to_json(&self) -> Value {
        let mut m = Map::new();
        let status = self
            .custom_status
            .as_deref()
            .unwrap_or(self.status.as_str());
        m.insert("status".into(), json!(status));
        m.insert("result".into(), self.result.clone());
        m.insert("traceback".into(), json!(self.traceback));
        m.insert("children".into(), Value::Array(self.children.clone()));
        let date = self
            .date_done
            .map(|d| d.to_rfc3339_opts(SecondsFormat::Micros, false));
        m.insert("date_done".into(), json!(date));
        if let Some(g) = &self.group_id {
            m.insert("group_id".into(), json!(g));
        }
        if let Some(p) = &self.parent_id {
            m.insert("parent_id".into(), json!(p));
        }
        m.insert("task_id".into(), json!(self.task_id));
        Value::Object(m)
    }

    /// Accepts both Celery 5.3 (naive UTC) and 5.7 (offset-aware) `date_done`.
    pub fn from_json(v: &Value) -> Result<Self, ProtocolError> {
        let obj = v
            .as_object()
            .ok_or_else(|| ProtocolError::InvalidBody("result meta is not an object".into()))?;
        let task_id = obj
            .get("task_id")
            .and_then(Value::as_str)
            .ok_or(ProtocolError::MissingField("task_id"))?
            .to_owned();
        let status_s = obj
            .get("status")
            .and_then(Value::as_str)
            .ok_or(ProtocolError::MissingField("status"))?;
        let (status, custom_status) = match TaskState::parse(status_s) {
            Some(s) => (s, None),
            None => (TaskState::Started, Some(status_s.to_owned())),
        };
        let children = match obj.get("children") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Array(a)) => a.clone(),
            Some(_) => return Err(ProtocolError::InvalidBody("children is not a list".into())),
        };
        let opt_s = |k: &str| obj.get(k).and_then(Value::as_str).map(str::to_owned);
        Ok(Self {
            task_id,
            status,
            custom_status,
            result: obj.get("result").cloned().unwrap_or(Value::Null),
            traceback: opt_s("traceback"),
            children,
            date_done: parse_time(obj.get("date_done"), "date_done")?,
            group_id: opt_s("group_id"),
            parent_id: opt_s("parent_id"),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    // Linux clocks have nanosecond resolution but date_done is stored with
    // microseconds (as Python does): a meta must equal its own round-trip.
    // A custom state (`update_state(state="PROGRESS")`) isn't ready, and is
    // written back under its own name.
    #[test]
    fn custom_state_roundtrips_and_is_not_ready() {
        let v = json!({
            "status": "PROGRESS", "result": {"done": 3}, "traceback": null,
            "children": [], "date_done": null, "task_id": "t1",
        });
        let meta = ResultMeta::from_json(&v).unwrap();
        assert!(!meta.status.is_ready());
        assert_eq!(meta.to_json()["status"], "PROGRESS");
        assert_eq!(meta.to_json()["result"], json!({"done": 3}));
    }

    #[test]
    fn nanosecond_now_roundtrips() {
        let now = Utc.timestamp_opt(1_767_323_045, 123_456_789).unwrap();
        let exc = ExceptionInfo {
            exc_type: "ValueError".into(),
            exc_message: vec![json!("x")],
            exc_module: "builtins".into(),
        };
        for meta in [
            ResultMeta::success("a".into(), json!(1), now),
            ResultMeta::failure("b".into(), exc, None, now),
            ResultMeta::revoked("c".into(), now),
        ] {
            assert_eq!(ResultMeta::from_json(&meta.to_json()).unwrap(), meta);
            assert_eq!(
                meta.date_done.unwrap().timestamp_subsec_nanos(),
                123_456_000
            );
        }
    }
}
