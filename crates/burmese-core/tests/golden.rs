use base64::Engine;
use burmese_core::protocol::{ProtocolError, parse_envelope};
use serde_json::{Value, json};
use std::path::Path;

fn each_version(f: impl Fn(&Path)) {
    let base = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    for v in ["celery-5.3", "celery-5.7"] {
        f(&base.join(v));
    }
}

fn read(d: &Path, rel: &str) -> Vec<u8> {
    std::fs::read(d.join(rel)).unwrap()
}

fn read_json(d: &Path, rel: &str) -> Value {
    serde_json::from_slice(&read(d, rel)).unwrap()
}

fn bytes(v: &Value) -> Vec<u8> {
    serde_json::to_vec(v).unwrap()
}

fn b64(v: &Value) -> String {
    base64::engine::general_purpose::STANDARD.encode(serde_json::to_vec(v).unwrap())
}

#[test]
fn parses_add() {
    each_version(|d| {
        let (env, m) = parse_envelope(&read(d, "messages/add.json")).unwrap();
        assert_eq!(m.task, "sampleapp.tasks.add");
        assert_eq!(m.args, vec![json!(2), json!(3)]);
        assert_eq!(m.retries, 0);
        assert_eq!(m.delivery_info.routing_key, "celery");
        assert!(!m.delivery_info.redelivered);
        assert!(!m.embed.has_workflow());
        assert_eq!(m.id, "00000000-0000-4000-8000-000000000001");
        assert_eq!(m.root_id.as_deref(), Some(m.id.as_str()));
        assert_eq!(m.timelimit, (None, None));
        assert!(!m.ignore_result);
        assert_eq!(m.correlation_id.as_deref(), Some(m.id.as_str()));
        assert!(m.reply_to.is_some());
        assert_eq!(m.headers["lang"], "py");
        assert_eq!(env.raw, read_json(d, "messages/add.json"));
    })
}

#[test]
fn parses_countdown_as_eta() {
    each_version(|d| {
        let (_, m) = parse_envelope(&read(d, "messages/countdown.json")).unwrap();
        assert!(m.eta.is_some());
    })
}

#[test]
fn parses_expires() {
    each_version(|d| {
        let (_, m) = parse_envelope(&read(d, "messages/expires.json")).unwrap();
        assert!(m.expires.is_some());
    })
}

#[test]
fn parses_priority() {
    each_version(|d| {
        let (_, m) = parse_envelope(&read(d, "messages/priority.json")).unwrap();
        assert_eq!(m.priority, Some(6));
    })
}

#[test]
fn parses_retry_and_unknown() {
    each_version(|d| {
        let (_, m) = parse_envelope(&read(d, "messages/retry.json")).unwrap();
        assert_eq!(m.retries, 1);
        assert!(m.eta.is_some());
        assert_eq!(m.parent_id.as_deref(), Some(m.id.as_str()));
        assert!(m.origin.is_some());
        let (_, u) = parse_envelope(&read(d, "messages/unknown.json")).unwrap();
        assert_eq!(u.task, "nope.missing");
        assert!(!u.ignore_result); // null -> false
        parse_envelope(&read(d, "messages/boom.json")).unwrap();
        parse_envelope(&read(d, "messages/revoked.json")).unwrap();
    })
}

#[test]
fn types_args_pass_through_untouched() {
    each_version(|d| {
        let (_, m) = parse_envelope(&read(d, "messages/types.json")).unwrap();
        assert_eq!(m.args[0]["dt"]["__type__"], "datetime");
        assert_eq!(m.args[0]["s"], "ünïcødé 🐍");
    })
}

#[test]
fn rejects_non_json_content_type() {
    each_version(|d| {
        let mut v = read_json(d, "messages/add.json");
        v["content-type"] = json!("application/x-python-serialize");
        let r = parse_envelope(&bytes(&v));
        assert!(matches!(r, Err(ProtocolError::UnsupportedContentType(_))));
    })
}

#[test]
fn rejects_unsupported_body_encoding() {
    each_version(|d| {
        let mut v = read_json(d, "messages/add.json");
        v["properties"]["body_encoding"] = json!("quoted-printable");
        let r = parse_envelope(&bytes(&v));
        assert!(matches!(r, Err(ProtocolError::UnsupportedBodyEncoding(_))));
    })
}

#[test]
fn rejects_protocol_v1() {
    each_version(|d| {
        let mut v = read_json(d, "messages/add.json");
        v["headers"].as_object_mut().unwrap().remove("task");
        let r = parse_envelope(&bytes(&v));
        assert!(matches!(r, Err(ProtocolError::UnsupportedProtocol)));
    })
}

#[test]
fn rejects_invalid_json_and_bad_body() {
    assert!(matches!(
        parse_envelope(b"not json"),
        Err(ProtocolError::InvalidJson(_))
    ));
    each_version(|d| {
        let mut v = read_json(d, "messages/add.json");
        v["body"] = json!("!!!notbase64!!!");
        let r = parse_envelope(&bytes(&v));
        assert!(matches!(r, Err(ProtocolError::InvalidBody(_))));
    })
}

#[test]
fn eta_naive_is_utc_and_offset_respected() {
    each_version(|d| {
        let mut v = read_json(d, "messages/add.json");
        v["headers"]["eta"] = json!("2026-01-02T03:04:05");
        let (_, m) = parse_envelope(&bytes(&v)).unwrap();
        assert_eq!(m.eta.unwrap().to_rfc3339(), "2026-01-02T03:04:05+00:00");
        v["headers"]["eta"] = json!("2026-01-02T03:04:05.5-06:00");
        let (_, m) = parse_envelope(&bytes(&v)).unwrap();
        assert_eq!(m.eta.unwrap().to_rfc3339(), "2026-01-02T09:04:05.500+00:00");
    })
}

#[test]
fn embed_has_workflow() {
    each_version(|d| {
        let mut v = read_json(d, "messages/add.json");
        let body = json!([[], {}, {"callbacks": [{"task": "x"}], "errbacks": [], "chain": null, "chord": null}]);
        v["body"] = json!(b64(&body));
        let (_, m) = parse_envelope(&bytes(&v)).unwrap();
        assert!(m.embed.has_workflow());
    })
}

#[test]
fn large_unicode_args_roundtrip() {
    let big = "🐍".repeat(1024 * 1024 / 4);
    let body = json!([[big.clone()], {}, {}]);
    let env = json!({
        "body": b64(&body),
        "content-encoding": "utf-8",
        "content-type": "application/json",
        "headers": {"lang": "py", "task": "t", "id": "i", "retries": 0},
        "properties": {"body_encoding": "base64", "delivery_info": {"exchange": "", "routing_key": "celery"}},
    });
    let (_, m) = parse_envelope(&bytes(&env)).unwrap();
    assert_eq!(m.args, vec![json!(big)]);
}
