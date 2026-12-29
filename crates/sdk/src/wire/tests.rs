//! The World Remote vectors a client runs: wire, error, stream read and
//! delivery.

use std::path::PathBuf;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use ciborium::value::Value;
use serde_json::Value as Json;
use workflow_sdk_rs_core::protocol::entities::Run;
use workflow_sdk_rs_core::protocol::event::{CreateEventRequest, Event, EventKind};
use workflow_sdk_rs_core::protocol::queue::{QueueHandlerResult, QueueOptions};
use workflow_sdk_rs_core::protocol::status::Status;
use workflow_sdk_rs_core::protocol::world::WorldErrorCode;

use super::delivery::{has_bearer, outcome_response, read_delivery};
use super::{from_wire, incoming};
use crate::worlds::remote::{End, FeedRead, StreamRead};

/// The SDK's CBOR encoders write a whole number as an integer.
#[test]
fn whole_numbers_read_as_floats() {
    let options = Value::Map(vec![
        (Value::Text("delaySeconds".into()), Value::Integer(5.into())),
        (Value::Text("retentionSeconds".into()), Value::Float(1.5)),
    ]);
    let options: QueueOptions = from_wire(options).unwrap();
    assert_eq!(options.delay_seconds, Some(5.0));
    assert_eq!(options.retention_seconds, Some(1.5));
}

#[test]
fn wire_vectors() {
    let mut count = 0;
    for vector in vectors("remoteWire") {
        let bytes = hex::decode(vector["cbor"].as_str().unwrap()).unwrap();
        let decoded = super::decode(&bytes).unwrap();
        let name = vector["name"].as_str().unwrap();
        assert!(
            same(&vector["value"], &decoded),
            "{name}: decodes to {decoded:?}"
        );
        let written = super::decode(&super::encode(&value(&vector["value"]))).unwrap();
        assert!(
            same(&vector["value"], &written),
            "{name}: encodes to {written:?}"
        );
        count += 1;
    }
    assert_eq!(count, 10);
}

#[test]
fn wire_records_read_as_rust_values() {
    let output = |name: &str| {
        let vector = vector(name);
        let bytes = hex::decode(vector["cbor"].as_str().unwrap()).unwrap();
        let mut decoded = super::decode(&bytes).unwrap();
        incoming(super::take(&mut decoded, "output").unwrap(), None)
    };
    let mut run = output("wire-response.json");
    for (key, zero) in [("updatedAt", 0), ("specVersion", 0)] {
        super::fill(&mut run, key, super::int(zero));
    }
    let run: Run = from_wire(run).unwrap();
    assert_eq!(run.status, Status::Completed);
    assert_eq!(run.input.unwrap().as_bytes(), b"devl[[1]]");
    assert_eq!(run.attributes["Order_ID"], "42");
    assert_eq!(
        run.created_at.0,
        super::parse_iso("2025-03-26T10:15:05.076Z").unwrap()
    );
    assert_eq!(run.started_at, None);

    let event: Event = from_wire(output("wire-event.json")).unwrap();
    match event.kind {
        EventKind::StepCompleted(data) => {
            assert_eq!(data.step_name, "step//./src/order//charge");
            assert_eq!(data.result.unwrap().as_bytes(), b"devl[1]");
        }
        other => panic!("read {other:?}"),
    }
    assert_eq!(
        event.created_at.0,
        super::parse_iso("2025-03-26T10:15:05.076Z").unwrap()
    );
}

#[test]
fn event_data_keeps_its_times() {
    let bytes = hex::decode(vector("wire-event-time.json")["cbor"].as_str().unwrap()).unwrap();
    let mut decoded = super::decode(&bytes).unwrap();
    let output = super::take(&mut decoded, "output").unwrap();
    let event: Event = from_wire(output.clone()).unwrap();
    let EventKind::WaitCreated(data) = &event.kind else {
        panic!("read {:?}", event.kind);
    };
    let resume_at = super::parse_iso("2025-03-26T10:20:05.076Z").unwrap();
    assert_eq!(data.resume_at.0, resume_at);

    let data = |event: &Value| {
        let Some(Value::Bytes(data)) = super::get(event, "data") else {
            panic!("no data in {event:?}");
        };
        super::decode(data).unwrap()
    };
    assert_eq!(
        super::get(&data(&super::to_wire(&event)), "resumeAt"),
        super::get(&data(&output), "resumeAt")
    );
}

#[test]
fn error_vectors() {
    let mut count = 0;
    for vector in vectors("remoteError") {
        let name = vector["name"].as_str().unwrap();
        let bytes = hex::decode(vector["cbor"].as_str().unwrap()).unwrap();
        let decoded = super::decode(&bytes).unwrap();
        assert!(
            same(&serde_json::json!({ "error": vector["error"] }), &decoded),
            "{name}"
        );
        let error = super::world_error_from(super::get(&decoded, "error").unwrap());
        let expect = &vector["expect"];
        assert_eq!(
            u64::from(super::status(&error)),
            expect["status"].as_u64().unwrap(),
            "{name}"
        );
        match expect["code"].as_str().unwrap() {
            "USAGE_READ_FAILED" => assert_eq!(error.sentinel, "usage_read_failed", "{name}"),
            "USAGE_UNAVAILABLE" => assert_eq!(error.sentinel, "usage_unavailable", "{name}"),
            _ => {
                let code = vector["error"]["code"].as_str().unwrap();
                assert_eq!(super::code_name(error.code), code, "{name}");
            }
        }
        // The error encodes again with the same code and status, unless it
        // had several names, of which a client's error keeps one.
        if vector["error"].get("also").is_none() {
            let sent = super::rpc_error(&error.clone().into());
            for (key, value) in [
                ("sdkCode", super::text(&sent, "sdkCode").map(Json::from)),
                (
                    "status",
                    super::integer(&sent, "status").map(|n| Json::from(n as u64)),
                ),
            ] {
                assert_eq!(value.as_ref(), vector["error"].get(key), "{name} {key}");
            }
        }
        if let Some(expected) = expect["name"]
            .as_str()
            .filter(|n| *n != "WorkflowWorldError")
        {
            assert_eq!(error.name.as_deref(), Some(expected), "{name}");
        }
        let fields = &expect["fields"];
        if let Some(seconds) = fields["retryAfter"].as_u64() {
            assert_eq!(
                error.retry_after.map(|after| after.0.div_ceil(1000)),
                Some(seconds)
            );
        }
        if let Some(run) = fields["conflictingRunId"].as_str() {
            assert_eq!(
                error.conflicting_run_id.as_ref().map(|r| r.0.as_str()),
                Some(run)
            );
        }
        count += 1;
    }
    assert_eq!(count, 11);
}

#[test]
fn stream_read_vectors() {
    let mut count = 0;
    for vector in vectors("remoteStreamRead") {
        let name = vector["name"].as_str().unwrap();
        let mut read = StreamRead::new(vector["startIndex"].as_i64().unwrap());
        let mut chunks = Vec::new();
        let mut error = None;
        for bytes in reads(&vector["reads"]) {
            if let Err(failure) = read.push(&bytes) {
                error = Some(failure);
                break;
            }
        }
        chunks.append(&mut read.chunks);
        if let Some(reconnect) = vector.get("reconnect") {
            assert_eq!(read.end, None, "{name}");
            assert_eq!(
                read.next,
                reconnect["startIndex"].as_i64().unwrap(),
                "{name}"
            );
            read = StreamRead::new(read.next);
            for bytes in reads(&reconnect["reads"]) {
                read.push(&bytes).unwrap();
            }
            chunks.append(&mut read.chunks);
        }
        let expect = &vector["expect"];
        let expected: Vec<(u64, Vec<u8>)> = expect["chunks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|chunk| {
                (
                    chunk["index"].as_u64().unwrap(),
                    chunk["data"].as_str().unwrap().as_bytes().to_vec(),
                )
            })
            .collect();
        let got: Vec<(u64, Vec<u8>)> = chunks
            .into_iter()
            .map(|chunk| (chunk.index, chunk.data.0.to_vec()))
            .collect();
        assert_eq!(got, expected, "{name}");
        match expect["end"].as_str().unwrap() {
            "end" => assert_eq!(read.end, Some(End::End), "{name}"),
            "error" => {
                assert_eq!(read.end, Some(End::Error), "{name}");
                let error = error.expect("the read failed");
                let expected = &expect["error"];
                assert_eq!(
                    super::code_name(error.code),
                    expected["code"].as_str().unwrap()
                );
                assert_eq!(
                    super::rpc_sentinel(&error.sentinel),
                    expected["sentinel"].as_str().unwrap()
                );
            }
            other => panic!("{name}: end {other}"),
        }
        count += 1;
    }
    assert_eq!(count, 3);
}

#[test]
fn events_feed_vectors() {
    let mut count = 0;
    for vector in vectors("remoteEventsFeed") {
        let name = vector["name"].as_str().unwrap();
        let mut read = FeedRead::default();
        let mut events = Vec::new();
        let mut error = None;
        for bytes in reads(&vector["reads"]) {
            for item in read.push(&bytes) {
                match item {
                    Ok(event) => events.push(event),
                    Err(failure) => error = Some(failure),
                }
            }
        }
        let expect = &vector["expect"];
        let expected: Vec<(String, String)> = expect["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|event| {
                (
                    event["eventId"].as_str().unwrap().to_owned(),
                    event["eventType"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        let got: Vec<(String, String)> = events
            .iter()
            .map(|event| {
                (
                    event.event_id.0.clone(),
                    event.kind.event_type().as_str().to_owned(),
                )
            })
            .collect();
        assert_eq!(got, expected, "{name}");
        match expect["end"].as_str().unwrap() {
            "end" => assert_eq!(read.end, Some(End::End), "{name}"),
            "cutOff" => assert_eq!(read.end, None, "{name}"),
            "error" => {
                assert_eq!(read.end, Some(End::Error), "{name}");
                let error = error.expect("the feed failed");
                let expected = &expect["error"];
                assert_eq!(
                    super::code_name(error.code),
                    expected["code"].as_str().unwrap()
                );
                assert_eq!(
                    super::rpc_sentinel(&error.sentinel),
                    expected["sentinel"].as_str().unwrap()
                );
            }
            other => panic!("{name}: end {other}"),
        }
        count += 1;
    }
    assert_eq!(count, 3);
}

#[test]
fn delivery_vectors() {
    let vector = vector("delivery.json");
    let request = &vector["request"];
    let mut builder = http::Request::builder().method(request["method"].as_str().unwrap());
    for (name, value) in request["headers"].as_object().unwrap() {
        builder = builder.header(name, value.as_str().unwrap());
    }
    let request = builder
        .body(Bytes::from(request["body"].as_str().unwrap().to_owned()))
        .unwrap();
    let delivery = read_authorized(
        vector["token"].as_str(),
        vector["prefix"].as_str().unwrap(),
        &request,
    )
    .unwrap();
    let expect = &vector["expect"];
    assert!(
        same(
            &expect["message"],
            &super::delivery::revive(delivery.message.clone())
        ),
        "{:?}",
        delivery.message
    );
    assert_eq!(
        delivery.queue_name,
        expect["metadata"]["queueName"].as_str().unwrap()
    );
    assert_eq!(
        delivery.message_id,
        expect["metadata"]["messageId"].as_str().unwrap()
    );
    assert_eq!(
        u64::from(delivery.attempt),
        expect["metadata"]["attempt"].as_u64().unwrap()
    );
    for outcome in vector["outcomes"].as_array().unwrap() {
        let result = if outcome["throws"] == Json::Bool(true) {
            Err(crate::Error::new("the handler threw"))
        } else {
            Ok(QueueHandlerResult {
                timeout_seconds: outcome["handler"]["timeoutSeconds"].as_f64(),
            })
        };
        let (status, body) = outcome_response(&result);
        assert_eq!(u64::from(status), outcome["status"].as_u64().unwrap());
        if let Some(expected) = outcome.get("body") {
            assert_eq!(&body, expected);
        }
    }
}

#[test]
fn delivery_refused_vectors() {
    let vector = vector("delivery-refused.json");
    for case in vector["cases"].as_array().unwrap() {
        let mut builder = http::Request::builder().method(case["method"].as_str().unwrap());
        for (name, value) in case["headers"].as_object().unwrap() {
            builder = builder.header(name, value.as_str().unwrap());
        }
        let request = builder.body(Bytes::from_static(b"{}")).unwrap();
        let refused = read_authorized(
            vector["token"].as_str(),
            vector["prefix"].as_str().unwrap(),
            &request,
        )
        .unwrap_err();
        assert_eq!(
            u64::from(refused.0),
            case["status"].as_u64().unwrap(),
            "{case}"
        );
    }
}

/// Reads a delivery as the remote World's queue handler does with the
/// default authorization: the method, then the token, then the request.
fn read_authorized(
    token: Option<&str>,
    prefix: &str,
    request: &http::Request<Bytes>,
) -> Result<super::delivery::FlowRequest, (u16, String)> {
    if request.method() != http::Method::POST {
        return Err((405, "method not allowed".into()));
    }
    if let Some(token) = token
        && !has_bearer(request.headers(), token)
    {
        return Err((401, "unauthorized".into()));
    }
    read_delivery(prefix, request)
}

#[test]
fn times_round_trip() {
    for text in ["2025-03-26T10:15:05.076Z", "1969-12-31T23:59:59.999Z"] {
        assert_eq!(super::format_iso(super::parse_iso(text).unwrap()), text);
    }
    assert_eq!(
        super::parse_iso("2025-03-26T12:15:05.0761234+02:00"),
        super::parse_iso("2025-03-26T10:15:05.076Z")
    );
}

#[test]
fn errors_name_their_sentinels_in_table_order() {
    let mut error = crate::worlds::world_error(WorldErrorCode::Internal, "failed");
    error.sentinel = "usage_read_failed".into();
    let failure = super::Failure {
        error: Box::new(error),
        details: None,
        also: vec![("deadline_exceeded", None)],
    };
    let value = super::rpc_error(&failure);
    assert_eq!(super::text(&value, "sentinel"), Some("usage_read_failed"));
    assert_eq!(super::text(&value, "code"), Some("internal"));
    let read = super::world_error_from(&value);
    assert_eq!(read.sentinel, "usage_read_failed");
}

#[test]
fn errors_outside_the_table_travel_as_the_sdks_code() {
    let mut error = crate::worlds::world_error(WorldErrorCode::Conflict, "refused");
    error.sentinel = "batch-earlier-position-failed".into();
    let value = super::rpc_error(&error.into());
    assert_eq!(super::text(&value, "sentinel"), None);
    assert_eq!(
        super::text(&value, "sdkCode"),
        Some("batch-earlier-position-failed")
    );
    let read = super::world_error_from(&value);
    assert_eq!(read.sentinel, "batch-earlier-position-failed");
}

#[test]
fn an_error_named_without_a_sentinel_takes_its_names() {
    let mut error = crate::worlds::world_error(WorldErrorCode::Internal, "too long");
    error.name = Some("AttributeValidationError".into());
    let value = super::rpc_error(&error.into());
    assert_eq!(super::text(&value, "sentinel"), Some("attribute_invalid"));
    assert_eq!(super::text(&value, "code"), Some("invalid_argument"));
}

#[test]
fn lock_claim_refusals_carry_their_wake_ups_in_details() {
    use workflow_sdk_rs_core::protocol::ids::RunId;
    use workflow_sdk_rs_core::protocol::time::Timestamp;
    use workflow_sdk_rs_core::protocol::world::{LockHandoff, LockTickRef};

    let mut error = crate::worlds::world_error(WorldErrorCode::TooEarly, "waiting");
    error.sentinel = "too_early".into();
    error.retry_at = Some(Timestamp(1_700_000_000_000));
    error.lock_tick = Some(Box::new(LockTickRef {
        id: "lt:1".into(),
        at: Timestamp(1_700_000_005_000),
    }));
    error.lock_handoffs = vec![LockHandoff {
        run_id: RunId("wrun_waiter".into()),
        correlation_id: "lock_01".into(),
        fencing_token: 3,
        ..LockHandoff::default()
    }];
    let failure = super::Failure {
        error: Box::new(error.clone()),
        details: None,
        also: Vec::new(),
    };
    let value = super::rpc_error(&failure);
    let details = super::get(&value, "details").expect("the refusal has details");
    for key in ["retryAt", "lockTick", "lockHandoffs"] {
        assert!(super::get(details, key).is_some(), "details lack {key}");
        assert!(
            super::get(&value, key).is_none(),
            "{key} is outside details"
        );
    }
    let read = super::world_error_from(&value);
    assert_eq!(read.retry_at, error.retry_at);
    assert_eq!(read.lock_tick, error.lock_tick);
    assert_eq!(read.lock_handoffs, error.lock_handoffs);
}

#[test]
fn hook_refusals_name_the_token_and_its_holder_in_details() {
    let mut error = crate::worlds::world_error(WorldErrorCode::Conflict, "taken");
    error.sentinel = "hook_force_claimed".into();
    error.conflicting_run_id = Some("wrun_new".into());
    error.token = Some("tok".into());
    error.claimed_by_hook_id = Some(Box::new("hook_new".into()));
    let value = super::rpc_error(&error.clone().into());
    let details = super::get(&value, "details").expect("the refusal has details");
    for (key, expected) in [
        ("token", "tok"),
        ("runId", "wrun_new"),
        ("hookId", "hook_new"),
    ] {
        assert_eq!(
            super::get(details, key).and_then(Value::as_text),
            Some(expected)
        );
    }
    let read = super::world_error_from(&value);
    assert_eq!(read.conflicting_run_id, error.conflicting_run_id);
    assert_eq!(read.token, error.token);
    assert_eq!(read.claimed_by_hook_id, error.claimed_by_hook_id);
}

/// Reports whether an actual value matches a vector's value: every key of
/// the expected maps, no others, and the markers for bytes, event data and
/// times.
fn same(expected: &Json, actual: &Value) -> bool {
    match expected {
        Json::Object(entries) if entries.len() == 1 && entries.contains_key("$bytes") => {
            let bytes = STANDARD
                .decode(entries["$bytes"].as_str().unwrap())
                .unwrap();
            actual == &Value::Bytes(bytes)
        }
        Json::Object(entries) if entries.len() == 1 && entries.contains_key("$data") => {
            match actual {
                Value::Bytes(bytes) => {
                    super::decode(bytes).is_ok_and(|data| same(&entries["$data"], &data))
                }
                _ => false,
            }
        }
        Json::Object(entries) if entries.len() == 1 && entries.contains_key("$time") => {
            match actual {
                Value::Tag(0, inner) => {
                    inner.as_text().and_then(super::parse_iso)
                        == entries["$time"].as_str().and_then(super::parse_iso)
                }
                Value::Tag(1, _) => {
                    super::incoming(actual.clone(), None)
                        .as_integer()
                        .map(i128::from)
                        == entries["$time"]
                            .as_str()
                            .and_then(super::parse_iso)
                            .map(i128::from)
                }
                _ => false,
            }
        }
        Json::Object(entries) => {
            let Some(map) = actual.as_map() else {
                return false;
            };
            map.len() == entries.len()
                && entries.iter().all(|(key, item)| {
                    map.iter()
                        .find(|(name, _)| name.as_text() == Some(key))
                        .is_some_and(|(_, value)| same(item, value))
                })
        }
        Json::Array(items) => match actual {
            Value::Array(values) => {
                values.len() == items.len() && items.iter().zip(values).all(|(i, v)| same(i, v))
            }
            _ => false,
        },
        Json::Null => actual.is_null(),
        Json::Bool(b) => actual == &Value::Bool(*b),
        Json::String(text) => actual.as_text() == Some(text),
        Json::Number(n) => match actual {
            Value::Integer(i) => n.as_f64() == Some(i128::from(*i) as f64),
            Value::Float(f) => n.as_f64() == Some(*f),
            _ => false,
        },
    }
}

/// A vector's value as CBOR.
fn value(json: &Json) -> Value {
    match json {
        Json::Object(entries) if entries.len() == 1 && entries.contains_key("$bytes") => {
            Value::Bytes(
                STANDARD
                    .decode(entries["$bytes"].as_str().unwrap())
                    .unwrap(),
            )
        }
        Json::Object(entries) if entries.len() == 1 && entries.contains_key("$data") => {
            Value::Bytes(super::encode(&value(&entries["$data"])))
        }
        Json::Object(entries) if entries.len() == 1 && entries.contains_key("$time") => Value::Tag(
            0,
            Box::new(Value::Text(entries["$time"].as_str().unwrap().into())),
        ),
        Json::Object(entries) => Value::Map(
            entries
                .iter()
                .map(|(key, item)| (Value::Text(key.clone()), value(item)))
                .collect(),
        ),
        Json::Array(items) => Value::Array(items.iter().map(value).collect()),
        Json::Null => Value::Null,
        Json::Bool(b) => Value::Bool(*b),
        Json::String(text) => Value::Text(text.clone()),
        Json::Number(n) => match n.as_i64() {
            Some(i) => super::int(i),
            None => Value::Float(n.as_f64().unwrap()),
        },
    }
}

fn reads(json: &Json) -> Vec<Vec<u8>> {
    json.as_array()
        .unwrap()
        .iter()
        .map(|read| hex::decode(read.as_str().unwrap()).unwrap())
        .collect()
}

fn vectors(kind: &str) -> Vec<Json> {
    let mut files: Vec<_> = std::fs::read_dir(directory())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    files.sort();
    files
        .into_iter()
        .map(|path| serde_json::from_slice::<Json>(&std::fs::read(path).unwrap()).unwrap())
        .filter(|vector| vector["kind"] == kind)
        .collect()
}

fn vector(file: &str) -> Json {
    serde_json::from_slice(&std::fs::read(directory().join(file)).unwrap()).unwrap()
}

fn directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../spec/vectors/world-remote")
}

#[test]
fn queue_messages_round_trip() {
    use std::collections::BTreeMap;
    use workflow_sdk_rs_core::protocol::entities::StartHook;
    use workflow_sdk_rs_core::protocol::payload::Payload as Bytes;
    use workflow_sdk_rs_core::protocol::queue::{
        QueuePayload, ReplayDivergence, RunInput, WaitContinuation, WorkflowInvokePayload,
    };
    use workflow_sdk_rs_core::protocol::time::Timestamp;

    let queue = "__wkf_workflow_order";
    let message = QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
        run_id: "wrun_1".into(),
        step_id: Some("step_1".into()),
        step_name: "charge".into(),
        step_attempt: Some(2),
        step_resent: true,
        step_created_at: Some(Timestamp(1_700_000_000_123)),
        deployment_mismatch_retry_count: 1,
        replay_divergence: Some(ReplayDivergence {
            event_id: String::new(),
            count: 3,
        }),
        run_spec_version: 9,
        complete_waits: vec!["wait_1".into()],
        recovery: true,
        wait_continuation: Some(WaitContinuation {
            correlation_id: "wait_2".into(),
            attempt: 1,
            resume_at_ms: Some(Timestamp(1_700_000_001_000)),
            hop_at_ms: None,
        }),
        run_input: Some(RunInput {
            input: Bytes::from(b"input".to_vec()),
            deployment_id: "dpl_1".into(),
            workflow_name: "order".into(),
            spec_version: 9,
            attributes: BTreeMap::from([("tier".into(), "gold".into())]),
            start_hook: Some(StartHook {
                token: "token_1".into(),
                hook_id: Some("hook_1".into()),
                token_retention_until: Some(Timestamp(1_700_000_002_000)),
                metadata: Some(Bytes::from(b"meta".to_vec())),
            }),
            environment: "production".into(),
            ..Default::default()
        }),
        trace_carrier: Some(BTreeMap::from([("traceparent".into(), "00-1".into())])),
        ..Default::default()
    }));
    let json = super::delivery::encode_message(&message, queue);
    assert_eq!(json, vector("queue-message.json")["message"], "{json}");
    let decoded = super::delivery::decode_message(queue, json).unwrap();
    assert_eq!(decoded, message);
}

/// Event data that is not a CBOR map is refused rather than read as none.
#[test]
fn undecodable_event_data_is_refused() {
    for data in [&br#"{"output":"aGk="}"#[..], &[0xff, 0x00], &[0x01]] {
        let event = Value::Map(vec![
            (
                Value::Text("eventType".into()),
                Value::Text("run_completed".into()),
            ),
            (Value::Text("data".into()), Value::Bytes(data.to_vec())),
        ]);
        let read: Result<CreateEventRequest, String> = from_wire(event);
        assert!(read.is_err(), "{data:?}: {read:?}");
    }
}
