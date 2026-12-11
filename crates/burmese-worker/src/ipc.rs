//! The supervisor side of the child-process IPC protocol.
//!
//! Newline-delimited UTF-8 JSON over one Unix socket the supervisor listens on
//! (the Python side encodes with `_native.dumps`, so kombu's `__type__` markers
//! pass through untouched). Never stdin/stdout, so task output can't corrupt it.
//!
//! - zygote → supervisor: `zygote_hello`, `forked`, `exited`.
//! - supervisor → zygote: `fork`.
//! - worker → supervisor: `hello` (with `tasks` when spawned), `done`
//!   (with `drain: true` when the worker wants to be replaced).
//! - supervisor → worker: `run`, `drain`.
use crate::options::TaskOptions;
use crate::pool::{Job, Outcome, OutcomeState};
use burmese_core::result::ExceptionInfo;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};

/// Frames the children send.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Inbound {
    ZygoteHello {
        pid: u32,
        tasks: Vec<String>,
        /// Peak RSS with the app loaded: every forked worker starts at least here.
        #[serde(default)]
        rss_kib: Option<u64>,
        /// Each task's delivery options, by name.
        #[serde(default)]
        options: Option<HashMap<String, TaskOptions>>,
    },
    Forked {
        worker_id: usize,
        pid: u32,
    },
    Exited {
        worker_id: usize,
        pid: u32,
        exitcode: Option<i32>,
        signal: Option<i32>,
    },
    Hello {
        worker_id: usize,
        pid: u32,
        #[serde(default)]
        tasks: Option<Vec<String>>,
        /// Peak RSS before running anything: this worker's baseline.
        #[serde(default)]
        rss_kib: Option<u64>,
        /// With `tasks`, when spawned.
        #[serde(default)]
        options: Option<HashMap<String, TaskOptions>>,
    },
    Done {
        outcome: Value,
        rss_kib: u64,
        #[serde(default)]
        drain: bool,
    },
}

/// Frames the supervisor sends.
#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Outbound<'a> {
    Fork { worker_id: usize, threads: usize },
    Run { job: &'a Job },
    Drain,
}

impl Outbound<'_> {
    /// One encoded frame, newline included.
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = serde_json::to_vec(self).expect("frames always serialize");
        buf.push(b'\n');
        buf
    }
}

/// Reads frames until EOF. Lines that don't parse are logged and skipped.
pub struct FrameReader<R> {
    inner: BufReader<R>,
    line: Vec<u8>,
}

impl<R: AsyncRead + Unpin> FrameReader<R> {
    pub fn new(r: R) -> Self {
        Self {
            inner: BufReader::new(r),
            line: Vec::new(),
        }
    }

    /// The next frame; `None` at EOF or on a read error.
    pub async fn next(&mut self) -> Option<Inbound> {
        loop {
            self.line.clear();
            match self.inner.read_until(b'\n', &mut self.line).await {
                Ok(0) | Err(_) => return None,
                Ok(_) => {}
            }
            let line = self.line.trim_ascii();
            if line.is_empty() {
                continue;
            }
            match serde_json::from_slice(line) {
                Ok(frame) => return Some(frame),
                Err(e) => tracing::error!(
                    "unreadable frame from child process ({e}): {}",
                    String::from_utf8_lossy(&line[..line.len().min(200)])
                ),
            }
        }
    }
}

/// The outcome dict a worker reports (`burmese._child.runner.execute`).
pub fn parse_outcome(v: &Value) -> Result<Outcome, String> {
    let id = v
        .get("id")
        .and_then(Value::as_str)
        .ok_or("outcome without an id")?
        .to_owned();
    let state = match v.get("state").and_then(Value::as_str) {
        Some("SUCCESS") => OutcomeState::Success,
        Some("FAILURE") => OutcomeState::Failure,
        Some("RETRY") => OutcomeState::Retry,
        Some("IGNORED") => OutcomeState::Ignored,
        Some("REJECTED") => OutcomeState::Rejected {
            requeue: v.get("requeue").and_then(Value::as_bool).unwrap_or(false),
        },
        other => return Err(format!("outcome {id} has unknown state {other:?}")),
    };
    let exception = match v.get("exception") {
        None | Some(Value::Null) => None,
        Some(e) => Some(parse_exception(e)),
    };
    Ok(Outcome {
        id,
        state,
        result: v.get("result").cloned().unwrap_or(Value::Null),
        exception,
        traceback: v
            .get("traceback")
            .and_then(Value::as_str)
            .map(str::to_owned),
    })
}

fn parse_exception(e: &Value) -> ExceptionInfo {
    let s = |k: &str| e.get(k).and_then(Value::as_str).unwrap_or("").to_owned();
    let exc_message = match e.get("exc_message") {
        Some(Value::Array(a)) => a.clone(),
        None | Some(Value::Null) => Vec::new(),
        Some(other) => vec![other.clone()],
    };
    ExceptionInfo {
        exc_type: s("exc_type"),
        exc_message,
        exc_module: s("exc_module"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Map, json};

    #[test]
    fn hello_options_parse() {
        let frame = json!({
            "type": "zygote_hello", "pid": 1, "tasks": ["a"],
            "options": {"a": {"acks_late": true, "time_limit": 2.5}},
        });
        let Inbound::ZygoteHello { options, .. } = serde_json::from_value(frame).unwrap() else {
            panic!("not a zygote hello");
        };
        let a = &options.unwrap()["a"];
        assert!(a.acks_late && a.acks_on_failure && a.acks_on_timeout);
        assert_eq!(a.time_limit, Some(2.5));
        assert_eq!(a.rate_limit, None);
        let bare = json!({"type": "hello", "worker_id": 0, "pid": 7});
        let Inbound::Hello { options, .. } = serde_json::from_value(bare).unwrap() else {
            panic!("not a hello");
        };
        assert_eq!(options, None);
        assert!(TaskOptions::default().acks_on_failure);
    }

    #[tokio::test]
    async fn reads_frames_and_skips_garbage() {
        let data: &[u8] = b"{\"type\":\"forked\",\"worker_id\":1,\"pid\":42}\n\nnot json\n\
            {\"type\":\"exited\",\"worker_id\":1,\"pid\":42,\"exitcode\":null,\"signal\":9}\n\
            {\"type\":\"hello\",\"worker_id\":0,\"pid\":7}\n\
            {\"type\":\"done\",\"outcome\":{\"id\":\"a\"},\"rss_kib\":10}";
        let mut r = FrameReader::new(data);
        assert_eq!(
            r.next().await,
            Some(Inbound::Forked {
                worker_id: 1,
                pid: 42
            })
        );
        assert_eq!(
            r.next().await,
            Some(Inbound::Exited {
                worker_id: 1,
                pid: 42,
                exitcode: None,
                signal: Some(9)
            })
        );
        assert_eq!(
            r.next().await,
            Some(Inbound::Hello {
                worker_id: 0,
                pid: 7,
                tasks: None,
                rss_kib: None,
                options: None,
            })
        );
        assert_eq!(
            r.next().await,
            Some(Inbound::Done {
                outcome: json!({"id": "a"}),
                rss_kib: 10,
                drain: false
            })
        );
        assert_eq!(r.next().await, None);
    }

    #[test]
    fn encodes_frames() {
        assert_eq!(
            Outbound::Fork {
                worker_id: 2,
                threads: 4
            }
            .encode(),
            b"{\"type\":\"fork\",\"worker_id\":2,\"threads\":4}\n"
        );
        assert_eq!(Outbound::Drain.encode(), b"{\"type\":\"drain\"}\n");
        let job = Job {
            id: "x".into(),
            task: "t".into(),
            args: vec![json!("a\nb")],
            kwargs: Map::new(),
            request: json!({"id": "x"}),
            time_limit: None,
            soft_time_limit: Some(1.5),
        };
        let frame = Outbound::Run { job: &job }.encode();
        assert_eq!(frame.iter().filter(|&&b| b == b'\n').count(), 1);
        let v: Value = serde_json::from_slice(&frame).unwrap();
        assert_eq!(v["type"], "run");
        assert_eq!(v["job"]["args"][0], "a\nb");
    }

    #[test]
    fn parses_outcomes() {
        let o = parse_outcome(&json!({"id": "a", "state": "SUCCESS", "result": 5,
                                      "exception": null, "traceback": null}))
        .unwrap();
        assert_eq!(o.state, OutcomeState::Success);
        assert_eq!(o.result, json!(5));
        let o = parse_outcome(&json!({"id": "a", "state": "FAILURE", "result": null,
            "exception": {"exc_type": "ValueError", "exc_message": ["x"], "exc_module": "builtins"},
            "traceback": "Traceback..."}))
        .unwrap();
        assert_eq!(o.state, OutcomeState::Failure);
        let exc = o.exception.unwrap();
        assert_eq!(exc.exc_type, "ValueError");
        assert_eq!(exc.exc_message, vec![json!("x")]);
        assert_eq!(o.traceback.as_deref(), Some("Traceback..."));
        assert!(parse_outcome(&json!({"id": "a", "state": "WAT"})).is_err());
        assert!(parse_outcome(&json!({"state": "SUCCESS"})).is_err());
    }
}
