//! Celery task message protocol v2 (kombu JSON envelope) parsing.
//!
//! args/kwargs stay as kombu-JSON `Value`s; `__type__` dicts are not interpreted here.

use base64::Engine;
use chrono::{DateTime, NaiveDateTime, Utc};
use serde_json::{Map, Value, json};

/// The exact payload as received; re-pushed verbatim on restore.
#[derive(Debug, Clone, PartialEq)]
pub struct Envelope {
    pub raw: Value,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Embed {
    pub callbacks: Option<Value>,
    pub errbacks: Option<Value>,
    pub chain: Option<Value>,
    pub chord: Option<Value>,
}

impl Embed {
    /// True if any field is a non-null, non-empty value.
    pub fn has_workflow(&self) -> bool {
        [&self.callbacks, &self.errbacks, &self.chain, &self.chord]
            .into_iter()
            .any(|f| f.as_ref().is_some_and(non_empty))
    }
}

fn non_empty(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Array(a) => !a.is_empty(),
        Value::Object(o) => !o.is_empty(),
        Value::String(s) => !s.is_empty(),
        _ => true,
    }
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct DeliveryInfo {
    pub exchange: String,
    pub routing_key: String,
    pub redelivered: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TaskMessage {
    pub id: String,
    pub task: String,
    pub args: Vec<Value>,
    pub kwargs: Map<String, Value>,
    pub embed: Embed,
    pub eta: Option<DateTime<Utc>>,
    pub expires: Option<DateTime<Utc>>,
    pub retries: u32,
    pub root_id: Option<String>,
    pub parent_id: Option<String>,
    pub group: Option<String>,
    /// `(hard, soft)`
    pub timelimit: (Option<f64>, Option<f64>),
    pub argsrepr: Option<String>,
    pub kwargsrepr: Option<String>,
    pub origin: Option<String>,
    pub ignore_result: bool,
    pub priority: Option<u8>,
    pub delivery_info: DeliveryInfo,
    pub reply_to: Option<String>,
    pub correlation_id: Option<String>,
    /// All headers, for building the child request.
    pub headers: Map<String, Value>,
}

#[derive(Debug, thiserror::Error)]
pub enum ProtocolError {
    #[error("invalid JSON: {0}")]
    InvalidJson(String),
    #[error("unsupported content-type: {0}")]
    UnsupportedContentType(String),
    #[error("unsupported body_encoding: {0}")]
    UnsupportedBodyEncoding(String),
    #[error("unsupported protocol (no `task` header; protocol v1?)")]
    UnsupportedProtocol,
    #[error("missing field: {0}")]
    MissingField(&'static str),
    #[error("invalid body: {0}")]
    InvalidBody(String),
}

fn opt_string(v: Option<&Value>) -> Option<String> {
    v.and_then(Value::as_str).map(str::to_owned)
}

/// Parse ISO 8601 with or without an offset; naive times are UTC.
pub(crate) fn parse_time(
    v: Option<&Value>,
    field: &'static str,
) -> Result<Option<DateTime<Utc>>, ProtocolError> {
    let Some(v) = v else { return Ok(None) };
    if v.is_null() {
        return Ok(None);
    }
    let s = v
        .as_str()
        .ok_or_else(|| ProtocolError::InvalidBody(format!("{field} is not a string")))?;
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok(Some(dt.with_timezone(&Utc)));
    }
    for fmt in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(n) = NaiveDateTime::parse_from_str(s, fmt) {
            return Ok(Some(n.and_utc()));
        }
    }
    if let Ok(dt) = DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f%:z") {
        return Ok(Some(dt.with_timezone(&Utc)));
    }
    Err(ProtocolError::InvalidBody(format!(
        "{field}: bad timestamp {s:?}"
    )))
}

fn opt_f64(v: Option<&Value>) -> Option<f64> {
    v.and_then(Value::as_f64)
}

/// A task to publish, as a Celery 5.7 producer fills it (`app.amqp.as_task_v2`).
/// Python computes the reprs, ids and times; Rust builds the envelope.
#[derive(Debug, Clone, PartialEq, serde::Deserialize)]
pub struct OutgoingTask {
    pub id: String,
    pub task: String,
    pub args: Value,
    pub kwargs: Value,
    /// The routing key: the queue's list name.
    pub queue: String,
    #[serde(default)]
    pub priority: Option<u8>,
    /// ISO 8601, with the offset Celery writes.
    #[serde(default)]
    pub eta: Option<String>,
    #[serde(default)]
    pub expires: Option<String>,
    /// `properties.expiration`, which kombu sets from `expires`.
    #[serde(default)]
    pub expires_in_ms: Option<u64>,
    #[serde(default)]
    pub retries: u32,
    #[serde(default)]
    pub timelimit: (Option<f64>, Option<f64>),
    pub root_id: String,
    #[serde(default)]
    pub parent_id: Option<String>,
    pub argsrepr: String,
    pub kwargsrepr: String,
    pub origin: String,
    pub reply_to: String,
    #[serde(default)]
    pub ignore_result: bool,
    #[serde(default)]
    pub shadow: Option<String>,
    /// `properties.origin`: set by Celery's `Task.retry` (it passes `origin`).
    #[serde(default)]
    pub properties_origin: Option<String>,
}

/// The kombu JSON envelope a Celery 5.7 producer LPUSHes for `t`.
pub fn build_message(t: &OutgoingTask) -> Value {
    let body = json!([
        t.args,
        t.kwargs,
        {"callbacks": null, "errbacks": null, "chain": null, "chord": null}
    ]);
    let body = base64::engine::general_purpose::STANDARD.encode(body.to_string());
    let headers = json!({
        "lang": "py",
        "task": t.task,
        "id": t.id,
        "shadow": t.shadow,
        "eta": t.eta,
        "expires": t.expires,
        "group": null,
        "group_index": null,
        "retries": t.retries,
        "timelimit": [t.timelimit.0, t.timelimit.1],
        "root_id": t.root_id,
        "parent_id": t.parent_id,
        "argsrepr": t.argsrepr,
        "kwargsrepr": t.kwargsrepr,
        "origin": t.origin,
        "ignore_result": t.ignore_result,
        "replaced_task_nesting": 0,
        "stamped_headers": null,
        "stamps": {},
    });
    let mut props = json!({
        "correlation_id": t.id,
        "reply_to": t.reply_to,
        "delivery_mode": 2,
        "delivery_info": {"exchange": "", "routing_key": t.queue},
        "priority": t.priority.unwrap_or(0),
        "body_encoding": "base64",
        "delivery_tag": uuid::Uuid::new_v4().to_string(),
    });
    if let Some(ms) = t.expires_in_ms {
        props["expiration"] = json!(ms.to_string());
    }
    if let Some(o) = &t.properties_origin {
        props["origin"] = json!(o);
    }
    json!({
        "body": body,
        "content-encoding": "utf-8",
        "content-type": "application/json",
        "headers": headers,
        "properties": props,
    })
}

pub fn parse_envelope(bytes: &[u8]) -> Result<(Envelope, TaskMessage), ProtocolError> {
    let raw: Value =
        serde_json::from_slice(bytes).map_err(|e| ProtocolError::InvalidJson(e.to_string()))?;
    let obj = raw
        .as_object()
        .ok_or_else(|| ProtocolError::InvalidJson("envelope is not an object".into()))?;

    let content_type = obj
        .get("content-type")
        .and_then(Value::as_str)
        .unwrap_or("");
    if content_type != "application/json" {
        return Err(ProtocolError::UnsupportedContentType(
            content_type.to_owned(),
        ));
    }

    let props = obj
        .get("properties")
        .and_then(Value::as_object)
        .ok_or(ProtocolError::MissingField("properties"))?;
    let headers = obj
        .get("headers")
        .and_then(Value::as_object)
        .ok_or(ProtocolError::MissingField("headers"))?;

    let task = headers
        .get("task")
        .and_then(Value::as_str)
        .ok_or(ProtocolError::UnsupportedProtocol)?
        .to_owned();
    let id = headers
        .get("id")
        .and_then(Value::as_str)
        .ok_or(ProtocolError::MissingField("headers.id"))?
        .to_owned();

    let encoding = props
        .get("body_encoding")
        .and_then(Value::as_str)
        .unwrap_or("");
    if encoding != "base64" {
        return Err(ProtocolError::UnsupportedBodyEncoding(encoding.to_owned()));
    }
    let body_str = obj
        .get("body")
        .and_then(Value::as_str)
        .ok_or(ProtocolError::MissingField("body"))?;
    let body_bytes = base64::engine::general_purpose::STANDARD
        .decode(body_str)
        .map_err(|e| ProtocolError::InvalidBody(format!("base64: {e}")))?;
    let body: Value = serde_json::from_slice(&body_bytes)
        .map_err(|e| ProtocolError::InvalidBody(format!("json: {e}")))?;
    let parts = body
        .as_array()
        .filter(|a| a.len() >= 2)
        .ok_or_else(|| ProtocolError::InvalidBody("expected [args, kwargs, embed]".into()))?;
    let args = parts[0]
        .as_array()
        .ok_or_else(|| ProtocolError::InvalidBody("args is not a list".into()))?
        .clone();
    let kwargs = match &parts[1] {
        Value::Object(m) => m.clone(),
        Value::Null => Map::new(),
        _ => return Err(ProtocolError::InvalidBody("kwargs is not an object".into())),
    };
    let embed = match parts.get(2) {
        Some(Value::Object(m)) => {
            let get = |k: &str| m.get(k).filter(|v| !v.is_null()).cloned();
            Embed {
                callbacks: get("callbacks"),
                errbacks: get("errbacks"),
                chain: get("chain"),
                chord: get("chord"),
            }
        }
        _ => Embed::default(),
    };

    let di = props.get("delivery_info").and_then(Value::as_object);
    let delivery_info = DeliveryInfo {
        exchange: di
            .and_then(|d| d.get("exchange"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
        routing_key: di
            .and_then(|d| d.get("routing_key"))
            .and_then(Value::as_str)
            .ok_or(ProtocolError::MissingField(
                "properties.delivery_info.routing_key",
            ))?
            .to_owned(),
        redelivered: di
            .and_then(|d| d.get("redelivered"))
            .and_then(Value::as_bool)
            .unwrap_or(false),
    };

    let timelimit = match headers.get("timelimit").and_then(Value::as_array) {
        Some(a) => (opt_f64(a.first()), opt_f64(a.get(1))),
        None => (None, None),
    };

    let msg = TaskMessage {
        id,
        task,
        args,
        kwargs,
        embed,
        eta: parse_time(headers.get("eta"), "eta")?,
        expires: parse_time(headers.get("expires"), "expires")?,
        retries: headers
            .get("retries")
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(0),
        root_id: opt_string(headers.get("root_id")),
        parent_id: opt_string(headers.get("parent_id")),
        group: opt_string(headers.get("group")),
        timelimit,
        argsrepr: opt_string(headers.get("argsrepr")),
        kwargsrepr: opt_string(headers.get("kwargsrepr")),
        origin: opt_string(headers.get("origin")).or_else(|| opt_string(props.get("origin"))),
        ignore_result: headers
            .get("ignore_result")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        priority: props
            .get("priority")
            .and_then(Value::as_u64)
            .and_then(|n| u8::try_from(n).ok()),
        delivery_info,
        reply_to: opt_string(props.get("reply_to")),
        correlation_id: opt_string(props.get("correlation_id")),
        headers: headers.clone(),
    };
    Ok((Envelope { raw }, msg))
}

/// A failed task's stored envelope made ready to publish again, as the
/// dashboard's retry does: the same task id, headers and body under a fresh
/// `delivery_tag`, with no ETA or expiry (the retry runs now) and no
/// `redelivered` flags. `retries` is kept.
pub fn retry_payload(raw: &Value) -> Value {
    let mut v = raw.clone();
    if let Some(h) = v.get_mut("headers").and_then(Value::as_object_mut) {
        h.remove("redelivered");
        for k in ["eta", "expires"] {
            if h.contains_key(k) {
                h.insert(k.into(), Value::Null);
            }
        }
    }
    if let Some(p) = v.get_mut("properties").and_then(Value::as_object_mut) {
        p.insert(
            "delivery_tag".into(),
            Value::String(uuid::Uuid::new_v4().to_string()),
        );
        if let Some(di) = p.get_mut("delivery_info").and_then(Value::as_object_mut) {
            di.remove("redelivered");
        }
    }
    v
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn retry_payload_resets_delivery_and_schedule_only() {
        let raw = json!({
            "body": "W10=",
            "headers": {"id": "a", "retries": 3, "eta": "2026-01-01T00:00:00", "expires": "x", "redelivered": true},
            "properties": {"delivery_tag": "old", "priority": 6,
                           "delivery_info": {"routing_key": "q", "redelivered": true}},
        });
        let v = retry_payload(&raw);
        assert_ne!(v["properties"]["delivery_tag"], "old");
        assert_eq!(v["headers"]["eta"], Value::Null);
        assert_eq!(v["headers"]["expires"], Value::Null);
        assert!(v["headers"].get("redelivered").is_none());
        assert!(
            v["properties"]["delivery_info"]
                .get("redelivered")
                .is_none()
        );
        assert_eq!(
            (&v["body"], &v["headers"]["id"], &v["headers"]["retries"]),
            (
                &raw["body"],
                &raw["headers"]["id"],
                &raw["headers"]["retries"]
            )
        );
        assert_eq!(v["properties"]["priority"], 6);
    }
}
