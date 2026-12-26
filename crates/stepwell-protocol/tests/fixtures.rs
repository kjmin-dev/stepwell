//! Decodes and encodes every example in `fixtures/protocol/v1/`. A released example is never
//! changed, so a type that no longer accepts one breaks compatibility.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use stepwell_protocol::*;

type Check = fn(&str) -> Result<(), String>;

/// Decodes the text, encodes it again, and compares the values.
fn check<T: DeserializeOwned + Serialize>(text: &str) -> Result<(), String> {
    let decoded: T = serde_json::from_str(text).map_err(|error| error.to_string())?;
    let encoded = serde_json::to_value(&decoded).map_err(|error| error.to_string())?;
    let mut original: Value = serde_json::from_str(text).map_err(|error| error.to_string())?;
    // An event leaves out a field that is null, except for a result.
    if let Some(events) = original.get_mut("events").and_then(Value::as_array_mut) {
        for event in events.iter_mut().filter_map(Value::as_object_mut) {
            event.retain(|name, value| !value.is_null() || name == "result");
        }
    }
    if encoded == original {
        Ok(())
    } else {
        Err(format!("became {encoded:#}"))
    }
}

fn types() -> BTreeMap<&'static str, Check> {
    BTreeMap::from([
        ("amend.request", check::<Amendment> as Check),
        ("amend.response", check::<Applied>),
        ("attempt.message", check::<AttemptMessage>),
        ("attempt.request", check::<AttemptRequest>),
        ("cancel.response", check::<CanceledGraph>),
        ("claim.request", check::<Claim>),
        ("claim.response", check::<Claimed>),
        ("complete.accepted.response", check::<Completed>),
        ("complete.failed.request", check::<Complete>),
        ("complete.refused.response", check::<Completed>),
        ("complete.succeeded.request", check::<Complete>),
        ("complete.waiting.request", check::<Complete>),
        ("error.graph.response", check::<ErrorBody>),
        ("error.plain.response", check::<ErrorBody>),
        ("error.response", check::<ErrorBody>),
        ("events.ack.request", check::<Acknowledgment>),
        ("events.push", check::<EventBatch>),
        ("events.response", check::<EventList>),
        ("graph.response", check::<GraphView>),
        ("graphs.response", check::<GraphList>),
        ("heartbeat.request", check::<Heartbeat>),
        ("heartbeat.response", check::<Lease>),
        ("info.response", check::<Info>),
        ("inputs.response", check::<Inputs>),
        ("pool.limited.request", check::<PoolSettings>),
        ("pool.limited.response", check::<PoolView>),
        ("pool.rate.request", check::<PoolSettings>),
        ("pool.rate.response", check::<PoolView>),
        ("pool.request", check::<PoolSettings>),
        ("pool.response", check::<PoolView>),
        ("pool.tripped.response", check::<PoolView>),
        ("pools.response", check::<PoolList>),
        ("start.response", check::<Started>),
        ("submit.delay.request", check::<Submission>),
        ("submit.minimal.request", check::<Submission>),
        ("submit.request", check::<Submission>),
        ("submit.response", check::<Applied>),
        ("task.response", check::<TaskDetail>),
        ("tasks.response", check::<TaskList>),
        ("wake.response", check::<Woken>),
    ])
}

fn examples() -> BTreeMap<String, String> {
    let folder = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/protocol/v1");
    std::fs::read_dir(folder)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            let name = path.file_stem().unwrap().to_str().unwrap().to_owned();
            (name, std::fs::read_to_string(path).unwrap())
        })
        .collect()
}

#[test]
fn every_example_is_decoded_and_encoded() {
    let (types, examples) = (types(), examples());
    assert!(
        types
            .keys()
            .copied()
            .eq(examples.keys().map(String::as_str)),
        "a type or an example is missing"
    );
    for (name, text) in examples {
        types[name.as_str()](&text).unwrap_or_else(|error| panic!("{name}: {error}"));
    }
}

#[test]
fn responses_ignore_unknown_fields_and_requests_refuse_them() {
    for (name, text) in examples() {
        let mut value: Value = serde_json::from_str(&text).unwrap();
        value
            .as_object_mut()
            .unwrap()
            .insert("later".into(), Value::Bool(true));
        let result = types()[name.as_str()](&value.to_string());
        // The type accepts the field, but does not keep it.
        let is_accepted = result.is_err_and(|error| error.starts_with("became"));
        assert_eq!(is_accepted, !name.ends_with(".request"), "{name}");
    }
}

#[test]
fn unknown_values_do_not_break_a_client() {
    let event = r#"{"seq":1,"at":2,"type":"graph.paused","since":3}"#;
    let event: Event = serde_json::from_str(event).unwrap();
    assert_eq!(event.kind(), EventKind::Unknown);
    let error = r#"{"error":{"code":"new_code","message":"","retryable":true}}"#;
    let error: ErrorBody = serde_json::from_str(error).unwrap();
    assert_eq!(error.error.code, ErrorCode::Other("new_code".into()));
}

#[test]
fn a_result_can_be_null() {
    let text = r#"{"seq":1,"at":2,"type":"task.succeeded","task":"a","generation":1,"result":null,"digest":"sha256:0","reused":false,"timing":null}"#;
    let event: Event = serde_json::from_str(text).unwrap();
    let EventKind::Succeeded { result, .. } = event.kind() else {
        panic!("{:?}", event.kind());
    };
    assert_eq!(*result, Json::null());
}

#[test]
fn unknown_states_do_not_break_a_client() {
    assert_eq!(
        serde_json::from_str::<TaskState>(r#""paused""#).unwrap(),
        TaskState::Unknown
    );
    assert_eq!(
        serde_json::from_str::<PoolState>(r#""paused""#).unwrap(),
        PoolState::Unknown
    );
    let state: TaskState = serde_json::from_str(r#""retry_wait""#).unwrap();
    assert_eq!(state.as_str(), "retry_wait");
}

#[test]
fn every_event_type_has_a_view() {
    let list: EventList = serde_json::from_str(&examples()["events.response"]).unwrap();
    let kinds: Vec<EventKind<'_>> = list.events.iter().map(Event::kind).collect();
    assert!(matches!(
        kinds[..],
        [
            EventKind::Succeeded {
                reused: false,
                timing: Some(_),
                ..
            },
            EventKind::Succeeded {
                reused: true,
                timing: None,
                ..
            },
            EventKind::Failed { .. },
            EventKind::Skipped {
                dependency: "page-3/render",
                ..
            },
            EventKind::Settled { revision: 8, .. },
            EventKind::Canceled { revision: 8, .. },
        ]
    ));
}

#[test]
fn payloads_keep_their_exact_bytes() {
    let text = r#"{"owner":"o","tasks":[{"key":"a","kind":"k","pool":"p","class":0,"payload":{"b" : 1.50,"a":[ ]}}]}"#;
    let submission: Submission = serde_json::from_str(text).unwrap();
    assert_eq!(submission.tasks[0].payload.get(), r#"{"b" : 1.50,"a":[ ]}"#);
    assert_eq!(serde_json::to_string(&submission).unwrap(), text);
}

#[test]
fn codes_agree_with_their_text() {
    for code in ErrorCode::ALL {
        assert_eq!(ErrorCode::from(code.as_str()), *code);
        assert_eq!(
            code.is_retryable(),
            code.status() >= 500
                || matches!(code, ErrorCode::GraphDeleting | ErrorCode::RequestTimeout)
        );
    }
}
