//! A message built by `build_message` is what a Celery 5.7 producer sends.
use base64::Engine;
use burmese_core::protocol::{OutgoingTask, build_message, parse_envelope};
use serde_json::{Value, json};
use std::path::PathBuf;

fn fixture(case: &str) -> Value {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/celery-5.7/messages")
        .join(format!("{case}.json"));
    serde_json::from_str(&std::fs::read_to_string(&p).unwrap()).unwrap()
}

fn body(m: &Value) -> Value {
    let b = base64::engine::general_purpose::STANDARD
        .decode(m["body"].as_str().unwrap())
        .unwrap();
    serde_json::from_slice(&b).unwrap()
}

/// The `OutgoingTask` a Burmese client would send to reproduce `m`.
fn outgoing_from(m: &Value) -> OutgoingTask {
    let h = &m["headers"];
    let p = &m["properties"];
    let b = body(m);
    let s = |v: &Value| v.as_str().map(String::from);
    OutgoingTask {
        id: s(&h["id"]).unwrap(),
        task: s(&h["task"]).unwrap(),
        args: b[0].clone(),
        kwargs: b[1].clone(),
        queue: s(&p["delivery_info"]["routing_key"]).unwrap(),
        priority: p["priority"].as_u64().map(|n| n as u8),
        eta: s(&h["eta"]),
        expires: s(&h["expires"]),
        expires_in_ms: p["expiration"].as_str().map(|e| e.parse().unwrap()),
        retries: h["retries"].as_u64().unwrap() as u32,
        timelimit: (h["timelimit"][0].as_f64(), h["timelimit"][1].as_f64()),
        root_id: s(&h["root_id"]).unwrap(),
        parent_id: s(&h["parent_id"]),
        argsrepr: s(&h["argsrepr"]).unwrap(),
        kwargsrepr: s(&h["kwargsrepr"]).unwrap(),
        origin: s(&h["origin"]).unwrap(),
        reply_to: s(&p["reply_to"]).unwrap(),
        ignore_result: h["ignore_result"].as_bool().unwrap(),
        shadow: s(&h["shadow"]),
        properties_origin: s(&p["origin"]),
    }
}

#[test]
fn matches_celery_fixture() {
    for case in ["add", "countdown", "expires", "priority", "retry"] {
        let want = fixture(case);
        let got = build_message(&outgoing_from(&want));
        assert_eq!(body(&got), body(&want), "{case}: body");
        assert_eq!(got["headers"], want["headers"], "{case}: headers");
        for k in ["content-type", "content-encoding"] {
            assert_eq!(got[k], want[k], "{case}: {k}");
        }
        let (mut gp, mut wp) = (got["properties"].clone(), want["properties"].clone());
        let tag = gp.as_object_mut().unwrap().remove("delivery_tag").unwrap();
        uuid::Uuid::parse_str(tag.as_str().unwrap()).expect("delivery_tag is a uuid");
        wp.as_object_mut().unwrap().remove("delivery_tag");
        assert_eq!(gp, wp, "{case}: properties");
    }
}

#[test]
fn parses_back() {
    let t = outgoing_from(&fixture("countdown"));
    let raw = serde_json::to_vec(&build_message(&t)).unwrap();
    let (_, msg) = parse_envelope(&raw).unwrap();
    assert_eq!(msg.id, t.id);
    assert_eq!(msg.task, t.task);
    assert_eq!(msg.args, vec![json!(1), json!(1)]);
    assert!(msg.eta.is_some());
}
